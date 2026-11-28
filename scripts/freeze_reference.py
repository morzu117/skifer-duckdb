"""Freeze the core's Spark DataFrame reference using its unmodified parity harness.

Run from the skifer worktree, using its Spark-enabled venv (not this package's):

    export JAVA_HOME=/opt/homebrew/opt/openjdk@17
    export PATH="$JAVA_HOME/bin:$PATH"
    .venv/bin/python /Users/jhoubart/Projects/skifer-duckdb/scripts/freeze_reference.py \
        --skifer .

The core checkout must contain tests/parity. No Spark dependency is required to
replay the committed JSON. Dataset decimals are strings and dates are ISO;
normalized result decimals are tagged to distinguish numbers from numeric text.
"""

import argparse
import json
import subprocess
import sys
from contextlib import ExitStack, contextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path


def dataset_value(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError(f"Unsupported dataset type: {type(value).__name__}")


def result_value(value):
    if isinstance(value, Decimal):
        return {"decimal": str(value)}
    raise TypeError(f"Unsupported normalized type: {type(value).__name__}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skifer", type=Path, required=True)
    parser.add_argument("--out", type=Path, default=(
        Path(__file__).resolve().parents[1] / "tests/fixtures/parity_reference.json"
    ))
    args = parser.parse_args()
    root = args.skifer.resolve()
    sys.path.insert(0, str(root))

    import duckdb
    import pyspark
    from tests.conftest import spark as spark_fixture
    from tests.parity.conftest import duck, parity_spark
    from tests.parity.dataset import TABLES
    from tests.parity.harness import run_three_way
    from tests.parity.test_three_way_parity import CASES

    commit = subprocess.check_output(
        ["git", "-C", str(root), "rev-parse", "HEAD"], text=True,
    ).strip()
    dataset = {
        name: {
            "columns": [
                {"name": column, "spark_type": spark_type.simpleString(), "duckdb_type": duck_type}
                for column, spark_type, duck_type in columns
            ],
            "rows": rows,
        }
        for name, (columns, rows) in TABLES.items()
    }
    cases = []
    with ExitStack() as stack:
        spark = stack.enter_context(contextmanager(spark_fixture.__wrapped__)())
        stack.enter_context(contextmanager(parity_spark.__wrapped__)(spark))
        connection = stack.enter_context(contextmanager(duck.__wrapped__)())
        for case in CASES:
            outcome = run_three_way(spark, connection, case.yaml)
            assert outcome.rows_dataframe, f"Empty reference: {case.id}"
            assert outcome.rows_dataframe == outcome.rows_spark_sql == outcome.rows_duckdb, case.id
            relation = connection.sql(outcome.sql_duckdb)
            cases.append({
                "id": case.id, "yaml": case.yaml, "columns": outcome.columns,
                "rows_dataframe": outcome.rows_dataframe,
                "duckdb_columns": relation.columns,
                "duckdb_types": [str(dtype) for dtype in relation.types],
            })
            print(f"Frozen {case.id}", flush=True)
    payload = {
        "skifer_commit": commit,
        "duckdb_version": duckdb.__version__,
        "pyspark_version": pyspark.__version__,
        "dataset": json.loads(json.dumps(dataset, default=dataset_value)),
        "cases": cases,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(payload, default=result_value, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {len(cases)} cases from {commit} to {args.out}")


if __name__ == "__main__":
    main()
