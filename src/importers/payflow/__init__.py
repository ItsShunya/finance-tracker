"""Importer module for Payflow CSV files.

The app has no export, so the CSVs are made from screenshots by
src/converters/payflow.py. Each payment is booked at its full price on the
main account, a liability the next payroll pays off. "Your cost" and "Saved"
are left out, the saving shows up in the payroll as less IRPF.
"""

from typing import Any

from beancount.core.data import Directive, Meta, Transaction

from ...readers.csv_reader import CSVReader, CSVReaderOptions
from ...transactions.banking import BalanceStatement, BankingImporter


class PayflowImporter(BankingImporter):
    """Payflow CSV importer.

    Attributes:
        reader (CSVReader): Configured CSVReader instance.
    """

    IMPORTER_NAME: str = "Payflow"
    reader: CSVReader

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize the Payflow importer with configuration.

        Args:
            config: Configuration dictionary.
        """
        super().__init__(config)

        csv_options = CSVReaderOptions(
            max_rounding_error=0.04,
            header_identifier="",
            column_labels_line="Date,Time,Payee,Amount,Your cost,Saved",
            date_format="%Y-%m-%d",
            skip_comments="# ",
            header_map={
                "Date": "date",
                "Time": "time",
                "Payee": "payee",
                "Amount": "amount",
            },
            skip_transaction_types=[],
            transaction_type_map={},
            transformation_cb=lambda rdr: rdr,
        )

        self.reader = CSVReader(config, csv_options)
        self.reader.file_encoding = "utf-8"

    def build_metadata(
        self,
        file: str,
        metatype: str | None = None,
        data: dict[str, Any] | None = None,
    ) -> Meta:
        """Add the time of each payment, see cmp().

        Args:
            file: The file being imported.
            metatype: 'transaction' or 'balance'.
            data: The parsed CSV row, under 'transaction'.

        Returns:
            The metadata for the entry.
        """
        meta = super().build_metadata(file, metatype, data)
        if metatype == "transaction":
            meta["time"] = data["transaction"].time
        return meta

    def cmp(self, entry: Directive, other: Directive) -> bool:
        """Tell whether a payment is already in the ledger.

        beangulp's default takes the same amount within two days as a
        duplicate, but the same payments repeat (a T-casual is always 12,55
        EUR). The time tells them apart.

        Args:
            entry: An extracted transaction.
            other: An entry from the ledger.

        Returns:
            True if it's the same payment.
        """
        return (
            isinstance(other, Transaction)
            and other.date == entry.date
            and other.meta.get("time") == entry.meta.get("time")
            and entry.postings[0].units in [p.units for p in other.postings]
        )

    def get_balance_statement(
        self, file: str | None = None
    ) -> list[BalanceStatement]:
        """Return no balances, the app doesn't show one.

        Args:
            file: Optional file path (unused).

        Returns:
            Empty list.
        """
        return []
