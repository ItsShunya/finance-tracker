"""Main entrypoint for using beancount. This is the Python file to be executed.

Example usage (with uv):
- `uv run config.py extract -e ./ledger/main.bean ./documents/`
- `uv run config.py identify ./documents`
"""

import sys
from os import path

import beangulp
from beancount.core.data import Transaction
from smart_importer import PredictPayees, PredictPostings

from src.importers import (
    caixabank,
    myinvestor,
    n26,
    paycheck,
    payflow,
    paypal,
    revolut,
)

# beancount doesn't run from this directory
sys.path.insert(0, path.join(path.dirname(__file__)))

# The tests in tests/ run these directly, without smart_importer.
IMPORTERS = {
    "caixabank": caixabank.CaixabankImporter(
        {
            "main_account": "Assets:EU:CaixaBank:Checking",
            "filename_pattern": r"^\d{4}-\d{2}-CaixaBank\.ofx$",
            "account_number": "0101278127",
        }
    ),
    "paypal": paypal.PaypalImporter(
        {
            "main_account": "Assets:Online:Paypal:Checking",
            "filename_pattern": r"^\d{4}-\d{2}-Paypal\.csv$",
        }
    ),
    "revolut": revolut.RevolutImporter(
        {
            "main_account": "Assets:EU:Revolut:Checking",
            "filename_pattern": r"^\d{4}-\d{2}-Revolut\.csv$",
        }
    ),
    "n26_checking": n26.N26Importer(
        {
            "main_account": "Assets:EU:N26:Checking",
            "filename_pattern": r"^\d{4}-\d{2}-N26_Checking\.csv$",
        }
    ),
    "n26_saving": n26.N26Importer(
        {
            "main_account": "Assets:EU:N26:Saving",
            "filename_pattern": r"^\d{4}-\d{2}-N26_Saving\.csv$",
        }
    ),
    "myinvestor": myinvestor.MyInvestorImporter(
        {
            "main_account": "Assets:EU:MyInvestor:Checking",
            "filename_pattern": r"^\d{4}-\d{2}-MyInvestor\.csv$",
            "funds_account": "Assets:EU:MyInvestor:Funds",
            # Fund name as it appears in the export -> ISIN. The ISIN is the
            # commodity in the ledger, see accounts.bean.
            "funds": {
                "FIDELITY MSCI WORLD INDEX P AC": "IE00BYX5NX33",
                "VANGUARD EMERG MARKETS STOCK E": "IE0031786696",
                "VANGUARD GLOB SMALL CAP INDEX": "IE00B42W4L06",
                "VANGUARD GLOBAL BOND INDEX EUR": "IE00B18GC888",
                "ISHARES EURO GOVERNM BND INDEX": "IE00BD0NC037",
            },
        }
    ),
    # Made from screenshots of the app, see src/converters/payflow.py.
    "payflow": payflow.PayflowImporter(
        {
            "main_account": "Liabilities:Payflow",
            "filename_pattern": r"^\d{4}-\d{2}-Payflow\.csv$",
            "currency": "EUR",
        }
    ),
    # The net pay is matched with the salary deposit in the bank, which
    # goes to the same zero-sum account.
    "paycheck": paycheck.PaycheckImporter(
        {
            "main_account": "Assets:Zero-Sum-Accounts:Payroll",
            "filename_pattern": r"^\d{4}-\d{2}_.*\.pdf$",
            "currency": "EUR",
            "income_account": "Income:Salary",
            "deductions": {
                r"I\.R\.P\.F\.|Imp\.Ingr": "Expenses:Financial:Taxes:IRPF",
                r"COTIZACION": "Expenses:Financial:Taxes:SocialSecurity",
            },
            # The Payflow card is paid off by the next month's payslip.
            "in_kind": {
                r"Ticket": "Liabilities:Payflow",
                r"Seguro": "Expenses:Health:Insurance",
            },
        }
    ),
}

CONFIG = [
    PredictPostings().wrap(PredictPayees().wrap(importer))
    for importer in IMPORTERS.values()
]


def zero_sum_accounts(extracted, existing):
    """Book transfers on the zero-sum accounts, never on ZSA-Matched.

    The zerosum plugin moves the postings it matches to ZSA-Matched, and
    smart_importer learns from the ledger after that, so it suggests them.
    """

    def fix(entry):
        if not isinstance(entry, Transaction):
            return entry
        postings = [
            p._replace(
                account=p.account.replace("ZSA-Matched", "Zero-Sum-Accounts")
            )
            for p in entry.postings
        ]
        return entry._replace(postings=postings)

    return [
        (file, [fix(e) for e in entries], account, importer)
        for file, entries, account, importer in extracted
    ]


HOOKS = [zero_sum_accounts]

# Override the header on extracted text (if desired).
# extract.HEADER = ';; -*- mode: org; mode: beancount; coding: utf-8; -*-\n'


if __name__ == "__main__":
    ingest = beangulp.Ingest(CONFIG, HOOKS)
    ingest()
