"""Line up the amounts in ledger files, like the rest of the ledger.

Only postings are touched: their amounts are lined up on the decimal point at
column 50, which puts the currency of "-12.34 EUR" at column 54. bean-format
-c 54 does almost the same, but it also squashes the balance lines, whose
account doesn't fit before that column.

Usage:
    python -m src.util.align ledger/Payflow/2026/2026-11-payflow.bean
"""

import re
import sys
from pathlib import Path

# "  Account   -12.34 EUR ...": the account, the amount and the rest.
POSTING = re.compile(r"^(  [A-Z][^\s;]*)\s+([-+]?[\d,]*\.?\d+)\s+(\S.*)$")
DOT = 50


def align(line: str) -> str:
    """Line up the amount of a posting.

    Args:
        line: A line of a ledger file.

    Returns:
        The line with the amount's decimal point at DOT, or as it was if it
        isn't a posting with an amount.
    """
    match = POSTING.match(line)
    if not match:
        return line
    account, number, rest = match.groups()
    whole = number.split(".")[0]
    spaces = max(2, DOT - 1 - len(account) - len(whole))
    return f"{account}{' ' * spaces}{number} {rest}"


def main() -> None:
    """Align the files given on the command line, in place."""
    for name in sys.argv[1:]:
        path = Path(name)
        lines = path.read_text(encoding="utf-8").splitlines()
        aligned = "\n".join(align(line) for line in lines) + "\n"
        path.write_text(aligned, encoding="utf-8")


if __name__ == "__main__":
    main()
