"""Copied from skifer tests/parity/harness.py at eb1a4156061da7ac2402054a02c7f8e7f0495aae.

Keep normalization identical to the Spark oracle, without depending on its tests.
"""

from datetime import date, datetime
from decimal import Decimal


def _normalize(value):
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, (int, float, Decimal)):
        return Decimal(str(value)).quantize(Decimal("1e-9"))
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, str):
        return value
    raise AssertionError(f"Unsupported parity value type: {type(value).__name__}")


def _rows(rows, columns, ordered):
    indices = [columns.index(column) for column in ordered]
    normalized = [tuple(_normalize(row[i]) for i in indices) for row in rows]
    return sorted(normalized, key=lambda row: tuple((v is None, str(v)) for v in row))
