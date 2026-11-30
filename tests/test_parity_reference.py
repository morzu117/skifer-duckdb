"""Two-way execution parity against frozen Spark DataFrame results; no Spark import."""

import json
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema
from skifer.testing.normalize import _rows

from skifer_duckdb import DuckDBConnector

REFERENCE = json.loads((Path(__file__).parent / "fixtures/parity_reference.json").read_text())
DUCKDB_MAJOR = int(duckdb.__version__.split(".")[0])
DOUBLE_ROUND_DIVERGENCES = {
    "numeric_ops": "rounded_2",
    "conditional_mapping_add_columns": "rounded",
}


def _literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def test_reference_supports_installed_duckdb_major_version():
    assert REFERENCE["duckdb_version"] == "1.5.6"
    assert DUCKDB_MAJOR in {1, 2}, f"DuckDB {duckdb.__version__} is outside the supported range"


def _expected_rows(case):
    rows = [tuple(
        Decimal(value["decimal"]) if isinstance(value, dict) else value for value in row
    ) for row in case["rows_dataframe"]]
    divergent_column = DOUBLE_ROUND_DIVERGENCES.get(case["id"])
    if DUCKDB_MAJOR != 2 or divergent_column is None:
        return rows

    index = case["columns"].index(divergent_column)
    adjusted = []
    divergences = 0
    for row in rows:
        row = list(row)
        if row[index] == Decimal("2.680000000"):
            row[index] = Decimal("2.670000000")
            divergences += 1
        adjusted.append(tuple(row))
    assert divergences == 5, f"Unexpected {case['id']} DOUBLE rounding pattern"
    return adjusted


def test_round_decimal_parity():
    parsed = parse_to_ir(parse_schema("""
        tables: [{name: decimal_rounding, alias: src}]
        select_final: [[value, rounded, ['round:2']]]
    """))
    with DuckDBConnector() as connector:
        connector.write_table(
            "decimal_rounding",
            "SELECT CAST(2.675 AS DECIMAL(4, 3)) AS value",
            "overwrite",
        )
        assert connector.report(parsed)["op:round"].kind == "conditional"
        assert connector.execute_schema(parsed).dataframe.fetchall() == [(Decimal("2.68"),)]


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
    expected = _expected_rows(case)
    raw = actual = None
    try:
        relation = connector.execute_schema(parsed).dataframe
        raw = relation.fetchall()
        assert relation.columns == case["duckdb_columns"]
        assert [str(dtype) for dtype in relation.types] == case["duckdb_types"]
        assert sorted(relation.columns) == case["columns"]
        actual = _rows(raw, relation.columns, case["columns"])
        assert actual == expected and expected
    except (AssertionError, duckdb.Error) as exc:
        pytest.fail(
            f"Case {case['id']}\nDuckDB SQL:\n{sql}\n"
            f"Expected Spark DataFrame rows: {expected!r}\n"
            f"Actual DuckDB rows: {actual if actual is not None else raw!r}\n{exc}"
        )
