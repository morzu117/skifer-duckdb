from uuid import UUID

import pytest
import yaml
from skifer.semantic.access_policy import SemanticAccessDenied
from skifer.semantic.evidence import EvidencePolicy, hash_sql
from skifer.semantic.resolver import SemanticQuery

from skifer_duckdb import DuckDBConnector, semantic_engine


@pytest.fixture
def models_dir(tmp_path):
    model = {
        "key": "orders", "name": "orders", "table": "main.orders",
        "dimensions": [{"name": "country", "sql": "country", "type": "string"}],
        "metrics": [{"name": "revenue", "sql": "amount", "type": "sum"}],
    }
    (tmp_path / "orders.yaml").write_text(yaml.safe_dump({"models": [model]}))
    (tmp_path / "semantic_catalog.yaml").write_text(yaml.safe_dump({"models": [{
        "key": "orders", "file": "orders.yaml", "dimensions": ["country"], "metrics": ["revenue"],
    }]}))
    return str(tmp_path)


@pytest.mark.parametrize("catalog", [None, "memory"])
def test_semantic_query_and_evidence(models_dir, catalog):
    with DuckDBConnector() as connector:
        connector.write_table("orders", """
            SELECT * FROM (VALUES ('FR', 10), ('FR', 20), ('DE', 5)) AS data(country, amount)
        """, "overwrite")
        engine = semantic_engine(models_dir, connector, catalog=catalog)
        result = engine.query_with_evidence(
            SemanticQuery("orders", metrics=["revenue"], group_by=["country"]),
            evidence_policy=EvidencePolicy(include_sql=True),
        )
        assert sorted(result.dataframe.fetchall()) == [("DE", 5), ("FR", 30)]
        assert result.evidence.sql_dialect == "duckdb"
        sql = result.evidence.to_dict(include_sql=True)["sql_text"]
        assert "`" not in sql
        assert ('"memory"."main"."orders"' if catalog else '"main"."orders"') in sql
        assert result.evidence.sql_hash == hash_sql(sql)
        assert UUID(result.evidence.statement_id).version == 4
        assert sorted(connector.execute_sql(sql).fetchall()) == [("DE", 5), ("FR", 30)]


def test_default_connection_and_lazy_models(models_dir):
    engine = semantic_engine(models_dir)
    connector = engine.core._get_backend()
    try:
        assert isinstance(connector, DuckDBConnector)
        assert engine._cache == {}
        assert connector.execute_sql("SELECT 1").fetchall() == [(1,)]
    finally:
        connector.close()


def test_semantic_gate_is_kept(models_dir, monkeypatch):
    with DuckDBConnector() as connector:
        store = object()
        engine = semantic_engine(
            models_dir, connector, environment="PROD", certification_store=store,
            config={"environments": {"prod": {"semantic_certification_policy": "enforce"}}},
        )
        assert engine.certification_store is store
        monkeypatch.setattr(connector, "execute_sql_with_metadata", lambda _: pytest.fail("Executed"))
        with pytest.raises(SemanticAccessDenied):
            engine.query_with_evidence(SemanticQuery("orders", metrics=["revenue"]))
