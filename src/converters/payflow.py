"""Turn Payflow screenshots into CSVs for the Payflow importer.

Payflow is the flexible pay card: meals and public transport paid with it come
out of the gross salary, so they never reach the bank. The app has no export,
so this reads screenshots of its "Flexible Benefits Consumption" screen with
tesseract and writes one CSV per month, which is what goes in documents/.

In the app, filter by month and take screenshots from the monthly summary at
the top down to the 1st. They can overlap, and one run can take several
months as long as the screenshots are in order. It warns when a month's
payments don't add up to its summary: a screenshot is missing or something
was misread.

Usage:
    python -m src.converters.payflow Screenshot_*.jpg -o documents/Payflow
"""

import argparse
import csv
import re
import subprocess
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple

from beancount.core.number import D

# The app is in English: "16 April 2025", "MONTHLY SUMMARY OF APRIL 2025".
MONTHS = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
]
TIME = re.compile(r"\d{1,2}:\d{2}$")
AMOUNT = re.compile(r"[-+]?[\d.]*\d,\d{2}")
COLUMNS = ["Date", "Time", "Payee", "Amount", "Your cost", "Saved"]


class Word(NamedTuple):
    """A word found by tesseract: its left edge, vertical centre and text."""

    x: int
    y: float
    text: str


class Payment(NamedTuple):
    """A payment in the app's list."""

    date: date
    time: str
    payee: str
    amount: Decimal
    cost: Decimal
    saved: Decimal


def parse_amount(text: str) -> Decimal | None:
    """Turn "-12,55" into -12.55.

    Args:
        text: A word read from the screenshot.

    Returns:
        The amount, or None if the word isn't one.
    """
    match = AMOUNT.match(text)
    if not match:
        return None
    return D(match[0].replace(".", "").replace(",", "."))


def ocr(file: Path) -> str:
    """Run tesseract on a screenshot.

    --psm 11 looks for loose bits of text instead of paragraphs. It's the only
    mode that keeps the spaces in the bold payee names.

    Args:
        file: The screenshot.

    Returns:
        tesseract's TSV output: one line per word, with its position.
    """
    return subprocess.run(
        ["tesseract", str(file), "-", "--psm", "11", "tsv"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def read_rows(file: Path) -> tuple[int, list[list[Word]]]:
    """Read the words in a screenshot and put them back in rows.

    Args:
        file: The screenshot.

    Returns:
        The width of the image, and the rows top to bottom with their words
        left to right.
    """
    width, words = 0, []
    for line in ocr(file).splitlines()[1:]:
        level, _, _, _, _, _, left, top, w, h, _, text = line.split("\t")
        if level == "1":
            width = int(w)
        elif text.strip():
            words.append(Word(int(left), int(top) + int(h) / 2, text.strip()))

    rows: list[list[Word]] = []
    for word in sorted(words, key=lambda w: w.y):
        if rows and word.y - rows[-1][0].y < width / 50:
            rows[-1].append(word)
        else:
            rows.append([word])
    return width, [sorted(row) for row in rows]


def is_payee_row(row: list[Word], width: int) -> bool:
    """Tell whether a row has a payee in the middle and an amount on the right.

    The amount isn't parsed here: in the big bold digits tesseract sometimes
    loses the comma, and it's worked out from "Your cost" and "Saved" anyway.

    Args:
        row: The words in the row.
        width: The width of the image.

    Returns:
        True if it looks like the first row of a payment.
    """
    middle = any(0.15 < w.x / width < 0.7 for w in row)
    right = any(w.x / width > 0.7 and re.search(r"\d", w.text) for w in row)
    return middle and right


def read_screenshots(
    files: list[Path],
) -> tuple[list[Payment], dict[tuple[int, int], Decimal]]:
    """Read the payments and monthly totals in the screenshots.

    The app lists the payments newest first, under a heading for each day
    like "16 April 2025" (just "16 April" in the current year). Each month
    starts with a "MONTHLY SUMMARY OF APRIL 2025", whose first amount is the
    month's total. Each payment takes two rows: the payee and amount, then
    the time with "Your cost" and "Saved".

    The screenshots are read in order, so a payment at the top of one gets
    its date from the last heading in the one before, unless that one
    already had it.

    Args:
        files: The screenshots, in the order they were taken.

    Returns:
        The payments, and each month's total by (year, month).
    """
    payments: dict[tuple, list[Payment]] = {}
    totals = {}
    year = day = summary = None
    previous: set[tuple[str, Decimal]] = set()

    for file in files:
        width, rows = read_rows(file)
        found: dict[tuple, list[Payment]] = {}
        seen = set()
        pending = None
        # Until the first heading, the payments carry on from the last
        # screenshot, under its last heading.
        carried = True

        for row in rows:
            texts = [w.text for w in row]
            amounts = [w for w in row if parse_amount(w.text) is not None]

            if "SUMMARY" in texts and texts[-2].title() in MONTHS:
                year = int(texts[-1])
                summary = (year, MONTHS.index(texts[-2].title()) + 1)
                day = pending = None
                carried = False
            elif summary and amounts:
                totals[summary] = parse_amount(amounts[0].text)
                summary = None
            elif texts[0].isdigit() and texts[1:2] and texts[1] in MONTHS:
                if texts[2:] and texts[2].isdigit():
                    year = int(texts[2])
                month = MONTHS.index(texts[1]) + 1
                day = date(year, month, int(texts[0])) if year else None
                carried = False
            elif TIME.match(texts[0]):
                payment = None
                if pending:
                    payment = read_payment(file, row, width, day, *pending)
                pending = None
                if payment:
                    key = payment.date, payment.time, payment.amount
                    # A payment the last screenshot already had was under a
                    # heading that's out of view now, so its date is wrong.
                    if not (carried and key[1:] in previous):
                        found.setdefault(key, []).append(payment)
                    seen.add(key[1:])
            elif day and is_payee_row(row, width):
                # The category icon comes out as junk left of the payee.
                payee = [w.text for w in row if 0.15 < w.x / width < 0.7]
                # Long names are cut with "…", which comes out as 1 to 3 dots.
                payee = " ".join(payee).rstrip(". ")
                shown = [abs(parse_amount(w.text)) for w in amounts]
                pending = payee, shown[-1] if shown else None

        # Overlapping screenshots show the same payments again, but the same
        # payment twice in one screenshot really is two.
        for key, same in found.items():
            if len(same) > len(payments.get(key, [])):
                payments[key] = same
        previous = seen

    return sorted(p for same in payments.values() for p in same), totals


def read_payment(
    file: Path,
    row: list[Word],
    width: int,
    day: date,
    payee: str,
    shown: Decimal | None,
) -> Payment | None:
    """Read the second row of a payment: the time, "Your cost" and "Saved".

    The amount is always cost + saved. tesseract sometimes loses the comma in
    one of the three, but any two are enough.

    Args:
        file: The screenshot, for the warnings.
        row: The words in the row.
        width: The width of the image.
        day: The date of the payment.
        payee: The payee, from the row above.
        shown: The amount in the row above, if it could be read.

    Returns:
        The payment, or None if it can't be worked out.
    """
    amounts = [(w.x, parse_amount(w.text)) for w in row]
    left = [a for x, a in amounts if a is not None and x < width / 2]
    right = [a for x, a in amounts if a is not None and x > width / 2]
    cost = left[0] if left else None
    saved = right[0] if right else None

    if cost is None and shown is not None and saved is not None:
        cost = shown - saved
    if saved is None and shown is not None and cost is not None:
        saved = shown - cost
    if cost is None or saved is None:
        warn(f"{file.name}: couldn't read {payee} at {row[0].text}")
        return None
    if shown is not None and shown != cost + saved:
        warn(
            f"{file.name}: {payee} shows {shown}, but its cost and saving "
            f"add up to {cost + saved}"
        )
    return Payment(day, row[0].text, payee, -(cost + saved), cost, saved)


def convert(files: list[Path], folder: Path) -> list[Path]:
    """Write a CSV for each month in the screenshots.

    Args:
        files: The screenshots, in the order they were taken.
        folder: Where to write the CSVs.

    Returns:
        The CSVs written, named YYYY-MM-Payflow.csv.
    """
    payments, totals = read_screenshots(files)
    months: dict[tuple[int, int], list[Payment]] = {}
    for payment in payments:
        months.setdefault((payment.date.year, payment.date.month), [])
        months[payment.date.year, payment.date.month].append(payment)

    written = []
    for (year, month), rows in sorted(months.items()):
        spent = -sum(p.amount for p in rows)
        total = totals.get((year, month))
        if total is None:
            warn(f"{year}-{month:02d}: no monthly summary to check against")
        elif spent != total:
            warn(
                f"{year}-{month:02d}: the payments add up to {spent} but the "
                f"summary says {total}. Is a screenshot missing?"
            )

        path = folder / f"{year}-{month:02d}-Payflow.csv"
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(COLUMNS)
            for p in rows:
                # Skip the 0 € rows the app shows now and then.
                if p.amount:
                    writer.writerow(
                        [p.date, p.time, p.payee, p.amount, p.cost, p.saved]
                    )
        written.append(path)
    return written


def warn(message: str) -> None:
    """Print a warning.

    Args:
        message: What to print.
    """
    print(f"warning: {message}", file=sys.stderr)


def main() -> None:
    """Run the converter from the command line."""
    parser = argparse.ArgumentParser(
        description="Turn Payflow screenshots into a CSV per month."
    )
    parser.add_argument(
        "screenshots", nargs="+", type=Path, help="in the order taken"
    )
    parser.add_argument(
        "-o", "--output", type=Path, default=Path("."), help="CSV folder"
    )
    args = parser.parse_args()
    for path in convert(args.screenshots, args.output):
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
