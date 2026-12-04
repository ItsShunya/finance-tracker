"""Importer module for MyInvestor cash account CSV files.

The export only has the cash movements. Fund purchases show up as a payment
with the fund's name, so they get a second posting that buys the fund (by
ISIN, from the `funds` config). The export doesn't say how many units were
bought, so those postings come out with 0 units: fill them in with the units
shown in MyInvestor. bean-check reports the transaction as unbalanced until
then.
"""

from typing import Any

from beancount.core.amount import Amount
from beancount.core.data import Posting, Transaction
from beancount.core.number import MISSING, D
from beancount.core.position import CostSpec

from ...readers.csv_reader import CSVReader, CSVReaderOptions
from ...transactions.banking import BalanceStatement, BankingImporter


class MyInvestorImporter(BankingImporter):
    """MyInvestor cash account CSV importer.

    Config keys, besides the usual ones:
        funds_account: Account that holds the funds.
        funds: Fund name as it appears in the export -> ISIN.

    Attributes:
        reader (CSVReader): Configured CSVReader instance.
    """

    IMPORTER_NAME: str = "MyInvestor"
    reader: CSVReader

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize the MyInvestor importer with configuration.

        Args:
            config: Configuration dictionary.
        """
        super().__init__(config)

        csv_options = CSVReaderOptions(
            max_rounding_error=0.04,
            header_identifier="",
            column_labels_line=(
                "Fecha de operación;Fecha de valor;Concepto;Importe;Divisa"
            ),
            date_format="%d/%m/%Y",
            skip_comments="# ",
            header_map={
                "Fecha de operación": "date",
                "Concepto": "payee",
                "Divisa": "currency",
            },
            skip_transaction_types=[],
            transaction_type_map={},
            transformation_cb=self.transformations,
        )

        self.reader = CSVReader(config, csv_options)
        self.reader.csv_delimiter = ";"
        self.reader.file_encoding = "utf-8"

    def transformations(self, rdr: Any) -> Any:
        """Add the amount (with a decimal point) and an empty memo.

        Args:
            rdr: PETL table of parsed CSV rows.

        Returns:
            Transformed PETL table.
        """
        rdr = rdr.addfield("amount", lambda x: x["Importe"].replace(",", "."))
        rdr = rdr.addfield("memo", lambda x: "")
        return rdr

    def skip_transaction(self, ot: Transaction) -> bool:
        """Skip the empty 0 EUR row the account starts with.

        Args:
            ot: The parsed CSV row.

        Returns:
            True if the row moves no money.
        """
        return ot.amount == 0

    def add_custom_postings(self, entry: Transaction, ot: Transaction) -> None:
        """Add the fund posting to fund purchases.

        The units are left at 0 for the review, and the cost is left empty so
        Beancount works it out from the cash posting.

        Args:
            entry: The transaction being built.
            ot: The parsed CSV row.
        """
        isin = self.config.get("funds", {}).get(ot.payee)
        if not isin:
            return
        cost = CostSpec(MISSING, None, MISSING, None, None, False)
        entry.postings.append(
            Posting(
                self.config["funds_account"],
                Amount(D(0), isin),
                cost,
                None,
                None,
                None,
            )
        )

    def get_balance_statement(
        self, file: str | None = None
    ) -> list[BalanceStatement]:
        """Return no balances, the export doesn't include them.

        Args:
            file: Optional file path (unused).

        Returns:
            Empty list.
        """
        return []
