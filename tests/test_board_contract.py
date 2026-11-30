"""Board semantic contract exercised through the real DuckDB connector."""

from __future__ import annotations

import duckdb
import pytest
import yaml
from skifer.semantic.access_policy import (
    CertificationDecision,
    ConsumerContext,
    SemanticAccessDenied,
)
from skifer.semantic.evidence import hash_sql
from skifer.semantic.resolver import SemanticQuery

from skifer_duckdb import DuckDBConnector
from skifer_duckdb.semantic import semantic_engine

MODEL = {
    "key": "orders",
    "name": "orders",
    "table": "skifer_board_contract.orders",
    # Exercise the planner's parentheses around the curated predicate before RLS.
    "base_filter": "active = true OR region = 'South'",
    "row_policy": {"column": "tenant", "attribute": "tenant"},
    "dimensions": [{"name": "region", "sql": "region", "type": "string"}],
    "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
}


@pytest.fixture
def models_dir(tmp_path):
    models_dir = tmp_path / "semantic_models"
    models_dir.mkdir()
    (models_dir / "orders.yaml").write_text(
        yaml.safe_dump({"models": [MODEL]}), encoding="utf-8"
    )
    (models_dir / "semantic_catalog.yaml").write_text(
        yaml.safe_dump(
            {
                "models": [
                    {
                        "key": "orders",
                        "file": "orders.yaml",
                        "dimensions": ["region"],
                        "metrics": ["revenue"],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    return str(models_dir)


@pytest.fixture
def board_connector():
    connection = duckdb.connect(":memory:")
    connection.execute("CREATE SCHEMA skifer_board_contract")
    connection.execute(
        "CREATE TABLE skifer_board_contract.orders "
        "(tenant VARCHAR, region VARCHAR, amount INTEGER, active BOOLEAN)"
    )
    connection.execute(
        "INSERT INTO skifer_board_contract.orders VALUES "
        "('A', 'North', 12, true), ('A', 'South', 5, false), "
        "('B', 'North', 100, true), ('B', 'South', 7, false)"
    )
    connector = DuckDBConnector(connection=connection)
    try:
        yield connector
    finally:
        connector.close()
        connection.close()


def _rows(result):
    return sorted(result.dataframe.fetchall())


def test_board_rls_and_attested_sql_use_real_connector(
    models_dir, board_connector, monkeypatch
):
    executed_sql = []
    execute = board_connector.execute_sql_with_metadata

    def record_sql(sql):
        executed_sql.append(sql)
        return execute(sql)

    monkeypatch.setattr(board_connector, "execute_sql_with_metadata", record_sql)
    runtime = semantic_engine(models_dir, board_connector)
    query = SemanticQuery("orders", metrics=["revenue"], group_by=["region"])
    north_only = SemanticQuery(
        "orders",
        metrics=["revenue"],
        group_by=["region"],
        filters=[{"column": "region", "operator": "eq", "value": "North"}],
    )
    alice = ConsumerContext(
        "alice", "dashboard", user_id="alice", attributes={"tenant": "A"}
    )
    bob = ConsumerContext(
        "bob", "dashboard", user_id="bob", attributes={"tenant": "B"}
    )
    admin = ConsumerContext(
        "admin", "platform_admin", user_id="admin", attributes={"tenant": "A"}
    )

    alice_result = runtime.query_with_evidence(query, consumer_context=alice)
    bob_result = runtime.query_with_evidence(query, consumer_context=bob)
    admin_result = runtime.query_with_evidence(query, consumer_context=admin)
    filtered_result = runtime.query_with_evidence(north_only, consumer_context=alice)

    assert _rows(alice_result) == [("North", 12), ("South", 5)]
    assert _rows(bob_result) == [("North", 100), ("South", 7)]
    assert _rows(admin_result) == _rows(alice_result)
    assert _rows(filtered_result) == [("North", 12)]
    # Removing the user filter restores South, but never rows belonging to tenant B.
    assert _rows(runtime.query_with_evidence(query, consumer_context=alice)) == [
        ("North", 12),
        ("South", 5),
    ]

    assert alice_result.evidence.sql_hash == hash_sql(executed_sql[0])
    assert alice_result.evidence.sql_hash != bob_result.evidence.sql_hash
    assert alice_result.evidence.sql_dialect == "duckdb"
    assert all("tenant" in sql for sql in executed_sql)
    assert "'A'" not in str(alice_result.evidence.to_dict())


def test_missing_rls_attribute_denies_without_sql(models_dir, board_connector, monkeypatch):
    runtime = semantic_engine(models_dir, board_connector)
    monkeypatch.setattr(
        board_connector,
        "execute_sql_with_metadata",
        lambda _sql: pytest.fail("SQL executed after row-policy denial"),
    )

    with pytest.raises(SemanticAccessDenied) as denial:
        runtime.query_with_evidence(
            SemanticQuery("orders", metrics=["revenue"]),
            consumer_context=ConsumerContext("missing", "platform_admin"),
        )

    assert denial.value.decision == CertificationDecision.DENY


@pytest.mark.parametrize(
    ("mode", "decision"),
    [
        ("enforce", CertificationDecision.DENY),
        ("supervised", CertificationDecision.REQUIRE_HUMAN),
    ],
)
def test_certification_refusal_never_calls_connector(
    models_dir, board_connector, monkeypatch, mode, decision
):
    runtime = semantic_engine(
        models_dir,
        board_connector,
        config={"environments": {"dev": {"semantic_certification_policy": mode}}},
    )
    monkeypatch.setattr(
        board_connector,
        "execute_sql_with_metadata",
        lambda _sql: pytest.fail("SQL executed after certification refusal"),
    )
    reader = ConsumerContext(
        "alice", "dashboard", user_id="alice", attributes={"tenant": "A"}
    )

    with pytest.raises(SemanticAccessDenied) as denial:
        runtime.query_with_evidence(
            SemanticQuery("orders", metrics=["revenue"]), consumer_context=reader
        )

    assert denial.value.decision == decision
    assert denial.value.datasets == ("skifer_board_contract.orders",)
