"""Two-way execution parity against frozen Spark DataFrame results; no Spark import."""

import json
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema

from skifer_duckdb import DuckDBConnector
from tests._normalize import _rows

REFERENCE = json.loads((Path(__file__).parent / "fixtures/parity_reference.json").read_text())


def _literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


@pytest.fixture(scope="module")
def connector():
    with DuckDBConnector() as connector:
        for name, table in REFERENCE["dataset"].items():
            columns = table["columns"]
            values = ", ".join(
                "(" + ", ".join(
                    f"CAST({_literal(value)} AS {column['duckdb_type']})"
                    for value, column in zip(row, columns, strict=True)
                ) + ")" for row in table["rows"]
            )
            names = ", ".join('"' + column["name"] + '"' for column in columns)
            connector.write_table(name, f"SELECT * FROM (VALUES {values}) AS data({names})", "overwrite")
        yield connector


@pytest.mark.parametrize("case", REFERENCE["cases"], ids=lambda case: case["id"])
def test_frozen_dataframe_parity(connector, case):
    parsed = parse_to_ir(parse_schema(case["yaml"]))
    sql = connector.compile(parsed)
    expected = [tuple(
        Decimal(value["decimal"]) if isinstance(value, dict) else value for value in row
    ) for row in case["rows_dataframe"]]
    raw = actual = None
    try:
        relation = connector.execute_schema(parsed).dataframe
        raw = relation.fetchall()
        assert sorted(relation.columns) == case["columns"]
        actual = _rows(raw, relation.columns, case["columns"])
        assert actual == expected and expected
    except (AssertionError, duckdb.Error) as exc:
        pytest.fail(
            f"Case {case['id']}\nDuckDB SQL:\n{sql}\n"
            f"Expected Spark DataFrame rows: {expected!r}\n"
            f"Actual DuckDB rows: {actual if actual is not None else raw!r}\n{exc}"
        )
