"""Importer module for Spanish payslips (nóminas) in PDF.

Reads the usual Spanish payslip layout: a table of concepts with the
devengos (earnings) in one column and the deducciones in the next, and the
líquido a percibir (net pay) at the bottom. Each payslip becomes a single
transaction:

- Every devengo is income, on `income_account`.
- Each deducción goes to the account its concept matches in `deductions`,
  or reduces the income if none does (a "Reg. Nomina" regularization, say).
- The devengos matching `in_kind` weren't paid in cash but in kind, like the
  Payflow card or the health insurance, so they also get a posting on their
  account. The "Dcto.Conceptos en Especie" deducción, which takes them out
  of the net pay, is their sum, so it's left out.
- The net pay goes to the main account, a zero-sum account that matches it
  with the salary deposit in the bank.

Scanned payslips have no text to read and aren't picked up.
"""

import datetime
import logging
import re
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
from typing import Any

from beancount.core.amount import Amount
from beancount.core.data import Directive, Posting, Transaction, new_metadata
from beangulp import Importer, cache
from pypdf import PdfReader

# pypdf complains about the images in scanned payslips.
logging.getLogger("pypdf").setLevel(logging.ERROR)

AMOUNT = r"\d{1,3}(?:\.\d{3})*,\d\d"
# A concept: optional cuantía and precio, the code, the name and an amount.
CONCEPT = re.compile(
    rf"^ +(?:[\d,]+ +[\d,]+ +)?\d{{1,3}} +(\S.*?) {{2,}}({AMOUNT}) *$",
    re.MULTILINE,
)
# Amounts ending past this column are in the deducciones column.
DEDUCTIONS_COLUMN = 88
MONTHS = "ENE FEB MAR ABR MAY JUN JUL AGO SEP OCT NOV DIC".split()
DATE = re.compile(rf"(\d{{1,2}}) ({'|'.join(MONTHS)}) (\d{{4}}|\d{{2}})\b")
IN_KIND_DEDUCTION = "Dcto.Conceptos en Especie"


def pdf_text(file: str) -> str:
    """Return the text of every page in the PDF.

    Args:
        file: Path to the PDF.

    Returns:
        The text of all the pages.
    """
    return "\n".join(page.extract_text() for page in PdfReader(file).pages)


def number(text: str) -> Decimal:
    """Turn a Spanish amount like 1.869,33 into a Decimal."""
    return Decimal(text.replace(".", "").replace(",", "."))


class PaycheckImporter(Importer):
    """Spanish payslip PDF importer.

    Config keys:
        main_account: Account for the net pay.
        filename_pattern: Regex for the PDF file names.
        currency: Currency of the amounts.
        income_account: Account for the devengos.
        deductions: Concept regex -> account, for the deducciones.
        in_kind: Concept regex -> account, for the devengos paid in kind.
    """

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize the importer with configuration.

        Args:
            config: Configuration dictionary.
        """
        self.config = config

    def identify(self, file: str) -> bool:
        """Tell whether the file is a payslip with text in it.

        Args:
            file: Path to the file.

        Returns:
            True if it's a payslip this importer can read.
        """
        path = Path(file)
        return bool(
            path.suffix.lower() == ".pdf"
            and re.match(self.config["filename_pattern"], path.name)
            and "LIQUIDO A PERCIBIR" in cache.get_file(file).convert(pdf_text)
        )

    def account(self, file: str) -> str:
        """Return the main account."""
        return self.config["main_account"]

    def date(self, file: str) -> datetime.date:
        """Return the last day of the payslip's period."""
        return self.parse(file)["date"]

    def parse(self, file: str) -> dict[str, Any]:
        """Read the payslip.

        Args:
            file: Path to the PDF.

        Returns:
            The company, the period's end date, whether it's an extra pay,
            the concepts as (name, amount, is_deduction) and the net pay.
        """
        text = cache.get_file(file).convert(pdf_text)
        company = re.search(r"EMPRESA.*\n\s*(.+?)\s{2,}", text).group(1)
        period = re.search(r"PERIODO.*\n(.*)", text).group(1)
        day, month, year = DATE.findall(period)[-1]
        net = re.search(rf"LIQUIDO A PERCIBIR\s+({AMOUNT})", text).group(1)

        # The concepts table can go on for several pages.
        concepts = []
        for table in re.findall(
            r"CUANTIA PRECIO CONCEPTO.*?\n(.*?)\nBASE S\.S\.", text, re.DOTALL
        ):
            for m in CONCEPT.finditer(table):
                name = re.sub(" +", " ", m.group(1))
                deduction = m.end(2) - m.start() > DEDUCTIONS_COLUMN
                concepts.append((name, number(m.group(2)), deduction))

        return {
            "company": company,
            "date": datetime.date(
                int(year) + (2000 if len(year) == 2 else 0),
                MONTHS.index(month) + 1,
                int(day),
            ),
            "extra": "EXTRA" in period,
            "concepts": concepts,
            "net": number(net),
        }

    def cmp(self, entry: Directive, other: Directive) -> bool:
        """Tell whether a payslip is already in the ledger.

        beangulp's default would take the salary deposit in the bank as a
        duplicate, since it has the same amount on the same account. The
        account isn't compared either: once matched, the zerosum plugin
        moves the net pay to ZSA-Matched.

        Args:
            entry: An extracted transaction.
            other: An entry from the ledger.

        Returns:
            True if it's the same payslip: same company, date and net pay.
        """
        net = entry.postings[-1].units
        return (
            isinstance(other, Transaction)
            and other.date == entry.date
            and other.payee == entry.payee
            and net in [p.units for p in other.postings]
        )

    def match(self, mapping: dict[str, str], name: str) -> str | None:
        """Return the account of the first regex in mapping matching name."""
        matches = (a for r, a in mapping.items() if re.search(r, name))
        return next(matches, None)

    def extract(self, file: str, existing: list[Directive]) -> list[Directive]:
        """Turn the payslip into a transaction.

        Args:
            file: Path to the PDF.
            existing: Entries already in the ledger (unused).

        Returns:
            A list with the transaction.

        Raises:
            ValueError: If the concepts don't add up to the net pay.
        """
        payslip = self.parse(file)
        income = self.config["income_account"]

        # Amount per account, in order of appearance.
        amounts = defaultdict(Decimal)
        for name, amount, deduction in payslip["concepts"]:
            if not deduction:
                amounts[income] -= amount
                if account := self.match(self.config["in_kind"], name):
                    amounts[account] += amount
            elif name != IN_KIND_DEDUCTION:
                account = self.match(self.config["deductions"], name)
                amounts[account or income] += amount
        amounts[self.config["main_account"]] += payslip["net"]

        if sum(amounts.values()) != 0:
            raise ValueError(
                f"{file}: the concepts are {sum(amounts.values())} off the net"
            )

        currency = self.config["currency"]
        postings = [
            Posting(account, Amount(amount, currency), None, None, None, None)
            for account, amount in amounts.items()
        ]
        narration = "Paga extra" if payslip["extra"] else "Nómina"
        return [
            Transaction(
                new_metadata(file, 0),
                payslip["date"],
                "*",
                payslip["company"],
                narration,
                frozenset(),
                frozenset(),
                postings,
            )
        ]
