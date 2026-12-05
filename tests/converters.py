"""Check the Payflow converter against the sample screenshots.

It should turn tests/payflow/*.png into the CSVs next to them, which are also
the samples for the Payflow importer:
    uv run python -m tests.converters

After changing the converter on purpose, write the CSVs again with:
    uv run python -m src.converters.payflow tests/payflow/*.png \
        -o tests/payflow
"""

import difflib
import sys
import tempfile
from pathlib import Path

from src.converters.payflow import convert

samples = Path("tests/payflow")
failed = False
with tempfile.TemporaryDirectory() as tmp:
    for path in convert(sorted(samples.glob("*.png")), Path(tmp)):
        expected = samples / path.name
        diff = list(
            difflib.unified_diff(
                expected.read_text().splitlines(keepends=True),
                path.read_text().splitlines(keepends=True),
                str(expected),
                "converted",
            )
        )
        print(f"* {expected}  {'FAILED' if diff else 'PASSED'}")
        sys.stdout.writelines(diff)
        failed |= bool(diff)

sys.exit(failed)
