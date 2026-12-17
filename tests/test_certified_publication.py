"""Disk-backed qualification of the DuckDB publication profile."""

import subprocess
import sys
from contextlib import closing, contextmanager
from dataclasses import replace
from unittest.mock import patch
from uuid import uuid4

import duckdb
import pytest
import yaml
from skifer.core.ir import parse_to_ir
from skifer.observability.certification import canonicalize_contract
from skifer.observability.certification_store import SqliteCertificationStore
from skifer.observability.certified_conformance import CertifiedPublicationConformance
from skifer.observability.certified_publisher import (
    ConcurrentPublicationConflict,
    PortablePublicationChecks,
    publish_certified,
)
from skifer.observability.checks import NullCheck
from skifer.observability.publication import PublicationRun, RunState, persist_validation_report
from skifer.semantic.access_policy import SemanticAccessDenied
from skifer.semantic.resolver import SemanticQuery

from skifer_duckdb import DuckDBConnector, semantic_engine
from skifer_duckdb.certified_publication import DuckDBCertificationStore, DuckDBCertifiedPublisher


def product(**extra):
    return parse_to_ir(
        {
            "data_product": {"id": "sales.orders", "version": "1.0.0"},
            "contract": {"output": {"id": {"logical_type": "integer", "required": True}}},
            "tables": [{"name": "main.source", "alias": "orders"}],
            **extra,
        }
    )


def publish(publisher, *, parsed=None, store=None, run_id=None):
    return publish_certified(
        parsed or product(),
        target_fqn="main.orders",
        run_id=run_id or str(uuid4()),
        publisher=publisher,
        monitor=publisher.monitor,
        store=store or publisher.store,
    )


@contextmanager
def session(path):
    with (
        DuckDBConnector(str(path)) as connector,
        closing(DuckDBCertifiedPublisher(connector)) as pub,
    ):
        yield pub


def pair(conn):
    connector = DuckDBConnector(connection=conn)
    ids = ()
    if connector.table_exists("main.orders"):
        ids = tuple(
            row[0] for row in conn.execute("SELECT id FROM main.orders ORDER BY id").fetchall()
        )
    latest = None
    if connector.table_exists("_skifer_certification.runs"):
        rows = conn.execute("""
            SELECT payload ->> 'run_id' FROM _skifer_certification.runs
            WHERE (payload ->> 'state') = 'PROMOTED' AND (payload ->> 'dataset') = 'main.orders'
            ORDER BY (payload ->> 'occurred_at')::TIMESTAMPTZ DESC LIMIT 1
        """).fetchall()
        latest = rows[0][0] if rows else None
    return ids, latest


class TestDuckDBPublication(CertifiedPublicationConformance):
    expected_atomic = True
    target_fqn = "main.orders"

    @pytest.fixture(autouse=True)
    def setup(self, tmp_path):
        self.path = tmp_path / "warehouse.db"
        self.definition = canonicalize_contract(product())
        with session(self.path) as self.publisher:
            self.store = self.publisher.store
            with patch.object(
                self.publisher._tables, "write_table", wraps=self.publisher._tables.write_table
            ) as self.writes:
                yield

    def source(self, ids):
        values = ", ".join("(NULL)" if i is None else f"({int(i)})" for i in ids)
        return self.publisher.monitor.execute_sql(f"SELECT * FROM (VALUES {values}) t(id)")

    def validate(self, run, *, complete=True):
        report = PortablePublicationChecks.evaluate(
            self.publisher.monitor,
            [NullCheck(table=run.staging_fqn, column="id", severity="critical")],
            run.staging_fqn,
            False,
        )
        append = self.store.append_validation_record

        def record(marker):
            if complete or marker.kind != "complete":
                append(marker)

        with patch.object(self.store, "append_validation_record", record):
            persist_validation_report(report, self.store, run, self.definition)
        return report.results

    def visible(self):
        with self.second_connection() as conn:
            return self.read_on(conn)

    def replacements(self):
        return self.writes.call_count

    def stored_state(self, run):
        return self.store.get_run(run.run_id).state

    def rows(self, fqn):
        connector = self.publisher.monitor
        if connector.table_exists(fqn):
            result = connector.connection.table(fqn)
            return [dict(zip(result.columns, row)) for row in result.fetchall()]
        return None

    @property
    def writer_connection(self):
        return self.store.connection

    def read_on(self, connection):
        return pair(connection)

    @contextmanager
    def writer(self):
        with session(self.path) as publisher:
            yield publisher.store.connection, publisher

    def foreign_store(self):
        return closing(DuckDBCertificationStore(self.path.with_name("foreign.db")))

    def foreign_validation(self, run, foreign_run, kind):
        method = "get_validation_records" if kind == "records" else "get_check_results"
        foreign = [
            replace(row, run_id=foreign_run.run_id)
            for row in getattr(self.store, method)(run.run_id)
        ]
        return patch.object(self.store, method, return_value=foreign)

    def second_connection(self):
        return closing(duckdb.connect(str(self.path)))

    def after_replacement(self, callback):
        original = self.publisher._tables.write_table

        def write(*args):
            original(*args)
            callback()

        return patch.object(self.publisher._tables, "write_table", write)

    def test_two_writers_cannot_certify_each_others_snapshot(self):
        a, b = self._stage(10), self._stage(20)
        self.validate(a)
        self.validate(b)
        with self.writer() as (_, writer):
            with pytest.raises(ValueError, match="identity"):
                writer.commit_validated(
                    replace(a, staging_fqn=b.staging_fqn), self.definition, None
                )
            writer.commit_validated(b, self.definition, None)
        with pytest.raises(ConcurrentPublicationConflict):
            self.publisher.commit_validated(a, self.definition, None)
        assert self.visible() == ((20,), b.run_id)
        assert self.stored_state(a) == "STAGED"

    def test_duckdb_catalog_write_conflict(self):
        run = self._stage(10)
        self.validate(run)
        with self.second_connection() as other:
            other.execute("BEGIN")
            other.execute("CREATE TABLE main.orders AS SELECT 20 AS id")
            with pytest.raises(ConcurrentPublicationConflict) as caught:
                self.publisher.commit_validated(run, self.definition, None)
            assert str(caught.value) == "Concurrent publication conflict"
            assert type(caught.value.__cause__) is duckdb.TransactionException
            other.execute("ROLLBACK")
        assert self.stored_state(run) == "STAGED"
        assert self.visible() == ((), None)

    @pytest.mark.parametrize(
        "error",
        [
            duckdb.TransactionException("TransactionContext Error: transaction already active"),
            duckdb.TransactionException(
                "TransactionContext Error: unrelated error on conflict_log"
            ),
            duckdb.CatalogException("Catalog write-write conflict"),
        ],
    )
    def test_other_commit_errors_propagate(self, error):
        run = self._stage(10)
        self.validate(run)
        with (
            patch.object(self.publisher._tables, "write_table", side_effect=error),
            pytest.raises(type(error)) as caught,
        ):
            self.publisher.commit_validated(run, self.definition, None)
        assert caught.value is error
        assert self.stored_state(run) == "STAGED"
        assert self.visible() == ((), None)


def test_promote_then_query_under_enforce(tmp_path):
    model = {
        "key": "orders",
        "name": "orders",
        "table": "main.orders",
        "metrics": [{"name": "total", "sql": "id", "type": "sum"}],
    }
    (tmp_path / "orders.yaml").write_text(yaml.safe_dump({"models": [model]}))
    (tmp_path / "semantic_catalog.yaml").write_text(
        yaml.safe_dump({"models": [{"key": "orders", "file": "orders.yaml", "metrics": ["total"]}]})
    )
    path = tmp_path / "warehouse.db"
    with session(path) as pub, closing(DuckDBCertificationStore(path)) as store:
        pub.monitor.write_table("source", "SELECT 42 AS id", "overwrite")
        engine = semantic_engine(
            str(tmp_path),
            pub.monitor,
            certification_store=store,
            config={"environments": {"prod": {"semantic_certification_policy": "enforce"}}},
            environment="PROD",
        )
        query = SemanticQuery("orders", metrics=["total"])
        with pytest.raises(SemanticAccessDenied) as exc:
            engine.query_with_evidence(query)
        assert exc.value.reasons == ("MISSING",)
        result = publish(pub, store=store)
        assert result.state == "PROMOTED"
        assert store.get_latest_promoted("main.orders").run_id == result.run.run_id
        assert engine.query_with_evidence(query).dataframe.fetchall() == [(42,)]
        # Plan 51.9: the engine finds the promoted run's checks through the certificate.
        if "run_id" in getattr(type(store.get_certification("main.orders")), "__dataclass_fields__", {}):
            assert store.get_certification("main.orders").run_id == result.run.run_id


@pytest.mark.parametrize("fault", ["before_commit", "after_replace"])
def test_crash_reopen_retry_same_run(tmp_path, fault):
    path = tmp_path / "warehouse.db"
    with session(path) as pub:
        pub.monitor.write_table("source", "SELECT 1 AS id", "overwrite")
        first = publish(pub).run
        pub.monitor.write_table("source", "SELECT 2 AS id", "overwrite")
    run_id = str(uuid4())
    child = """
import os, sys
from tests.test_certified_publication import session, publish
path, fault, run_id = sys.argv[1:]
with session(path) as pub:
    if fault == 'before_commit':
        pub.commit_validated = lambda *args: os._exit(73)
    else:
        write = pub._tables.write_table
        def crash(*args):
            write(*args)
            os._exit(73)
        pub._tables.write_table = crash
    publish(pub, run_id=run_id)
"""
    assert (
        subprocess.run(
            [sys.executable, "-c", child, str(path), fault, run_id], check=False
        ).returncode
        == 73
    )
    with session(path) as pub:
        assert pair(pub.monitor.connection) == ((1,), first.run_id)
        event = pub.store.get_run(run_id)
        assert event.state == "STAGED"
        run = PublicationRun(run_id, event.target_fqn, event.staging_fqn, RunState.STAGED)
        definition = pub.store.get_contract_by_hash(event.contract_id, event.definition_hash)
        pub.commit_validated(run, definition, first.run_id)
    with session(path) as pub:
        assert pair(pub.monitor.connection) == ((2,), run_id)
        assert not pub.monitor.table_exists(run.staging_fqn)


def test_quarantine_after_reopen(tmp_path):
    path = tmp_path / "warehouse.db"
    with session(path) as pub:
        pub.monitor.write_table("source", "SELECT 1 AS id", "overwrite")
        good = publish(pub).run
        pub.monitor.write_table(
            "source", "SELECT * FROM (VALUES (1, 2), (2, NULL)) t(id, latest_id)", "overwrite"
        )
        parsed = product(
            tables=[
                {
                    "name": "main.source",
                    "alias": "orders",
                    "quality_checks": {"drop_nulls_in": ["id"]},
                }
            ],
            select_final=[["latest_id", "id"]],
        )
        bad = publish(pub, parsed=parsed)
        assert bad.state == "QUARANTINED"
    with session(path) as pub:
        event = pub.store.get_run(bad.run.run_id)
        assert event.state == "QUARANTINED"
        rows = pub.monitor.connection.table(event.quarantine_fqn).order("id NULLS LAST").fetchall()
        assert rows == [
            (2, "", event.run_id, "1.0.0"),
            (None, "NullCheck:0", event.run_id, "1.0.0"),
        ]
        assert not pub.monitor.table_exists(event.staging_fqn)
        assert pair(pub.monitor.connection) == ((1,), good.run_id)


@pytest.mark.parametrize("reason", ["sqlite", "foreign", "transaction", "nonportable", "delta"])
def test_refusals_before_any_write(tmp_path, reason):
    path = tmp_path / "warehouse.db"
    with (
        session(path) as pub,
        closing(SqliteCertificationStore(":memory:")) as sqlite,
        closing(DuckDBCertificationStore(tmp_path / "other.db")) as foreign,
    ):
        store = {"sqlite": sqlite, "foreign": foreign}.get(reason, pub.store)
        raw = {}
        message = "same file"
        if reason == "transaction":
            pub.monitor.connection.execute("BEGIN").fetchall()
            message = "active borrowed transaction"
        elif reason == "nonportable":
            raw = yaml.safe_load(
                "observability:\n  volume:\n    min_rows: 1\n    variation_threshold: 0.1"
            )
            message = "VolumeVariationCheck"
        elif reason == "delta":
            raw = {"sink": {"type": "delta"}}
            message = "sink: delta"
        with pytest.raises(ValueError, match=message):
            publish(pub, parsed=product(**raw), store=store)
        if reason == "transaction":
            pub.monitor.connection.execute("COMMIT").fetchall()
        assert not store.list_history("main.orders")
        for conn in (pub.monitor.connection, foreign.connection):
            assert not conn.execute("SELECT 1 FROM information_schema.tables").fetchall()
            assert not conn.execute(
                "SELECT 1 FROM information_schema.schemata WHERE schema_name LIKE '_skifer%'"
            ).fetchall()


def test_persistent_file_required():
    with DuckDBConnector() as monitor, pytest.raises(ValueError, match="persistent DuckDB file"):
        DuckDBCertifiedPublisher(monitor)


def test_same_file_registry_with_active_transaction_is_refused(tmp_path):
    path = tmp_path / "warehouse.db"
    with session(path) as pub, closing(DuckDBCertificationStore(path)) as other:
        other.connection.execute("BEGIN").fetchall()
        other.connection.execute("CREATE TABLE caller_work AS SELECT 1 AS id").fetchall()
        with pytest.raises(ValueError, match="active borrowed transaction"):
            publish(pub, store=other)
        assert not pub.monitor.table_exists("caller_work")
        other.connection.execute("COMMIT").fetchall()
        assert pub.monitor.table_exists("caller_work")
        assert not pub.store.list_history("main.orders")


def test_initial_publishers_arbitrate_from_empty_registry(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    path = tmp_path / "warehouse.db"
    with session(path) as pub:
        pub.monitor.write_table("source", "SELECT 0 AS id", "overwrite")
    ready = Barrier(2)

    def contender(value):
        with session(path) as pub:
            # The physical candidate belongs to this caller session.
            pub.monitor.connection.execute(
                f"CREATE TEMP TABLE candidate AS SELECT {value} AS id"
            ).fetchall()
            parsed = product(tables=[{"name": "temp.main.candidate", "alias": "orders"}])
            stage = pub.stage

            def wait_for_predecessors(*args):
                ready.wait(timeout=10)
                return stage(*args)

            with patch.object(pub, "stage", wait_for_predecessors):
                try:
                    return value, publish(pub, parsed=parsed).run.run_id
                except ConcurrentPublicationConflict:
                    return value, None

    with ThreadPoolExecutor(2) as pool:
        outcomes = list(pool.map(contender, (1, 2)))
    [(value, winner)] = [(value, run_id) for value, run_id in outcomes if run_id]
    with session(path) as pub:
        assert pair(pub.monitor.connection) == ((value,), winner)


def test_registry_contract_ambiguity_and_incident_lifecycle(tmp_path):
    from datetime import datetime, timezone

    from skifer.observability.incidents import Incident, IncidentStatus

    path = tmp_path / "registry.db"
    definition = canonicalize_contract(product())
    now = datetime.now(timezone.utc)
    incident = Incident("i1", "main.orders", "run", "volume", "critical", IncidentStatus.NEW, now)
    with closing(DuckDBCertificationStore(path)) as store:
        store.register_contract(definition)
        store.register_contract(definition)
        assert store.get_contract(definition.contract_id, definition.contract_version) == definition
        other = replace(definition, definition_hash="alternative")
        store.register_contract(other)
        with pytest.raises(ValueError, match="ambiguous definitions"):
            store.get_contract(definition.contract_id, definition.contract_version)
        assert store.get_contract_by_hash(other.contract_id, other.definition_hash) == other
        assert store.open_incident(incident) == incident
        assert store.open_incident(replace(incident, id="i2")) == incident
        assert store.get_open_incident(incident.target_fqn, incident.check_name) == incident
        assigned = store.update_incident("i1", IncidentStatus.ASSIGNED, at=now, assignee="owner")
        assert store.list_incidents(status=IncidentStatus.ASSIGNED) == [assigned]
        [closed] = store.resolve_open_incidents(
            incident.target_fqn, root_cause="recovered", resolved_at=now
        )
    with closing(DuckDBCertificationStore(path)) as store:
        assert closed.status == IncidentStatus.RESOLVED
        assert closed.root_cause == "recovered"
        assert store.get_incident("i1") == closed
        assert store.list_open_incidents(incident.target_fqn) == []


@pytest.mark.parametrize(
    "target, run_id",
    [
        ('main.orders";--', str(uuid4())),
        ("main.orders", "invalid'uuid"),
    ],
)
def test_invalid_publication_names_preserve_inventory(tmp_path, target, run_id):
    with session(tmp_path / "warehouse.db") as pub:
        pub.monitor.write_table("source", "SELECT 1 AS id", "overwrite")
        inventory = (
            "SELECT table_catalog, table_schema, table_name FROM information_schema.tables "
            "ORDER BY 1, 2, 3"
        )
        conn = pub.monitor.connection
        before = conn.execute(inventory).fetchall()
        with pytest.raises(ValueError):
            publish_certified(
                product(),
                target_fqn=target,
                run_id=run_id,
                publisher=pub,
                monitor=pub.monitor,
                store=pub.store,
            )
        assert conn.execute(inventory).fetchall() == before


def test_independent_databases_stage_concurrently(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    inside_stage = Barrier(2)

    def contender(path):
        with session(path) as pub:
            source = pub.monitor.execute_sql("SELECT 1 AS id")
            register = pub._stage_store.register_contract

            def register_together(definition):
                inside_stage.wait(timeout=10)
                register(definition)

            with patch.object(pub._stage_store, "register_contract", register_together):
                run = pub.stage(
                    source, "main.orders", canonicalize_contract(product()), str(uuid4())
                )
            assert pub.store.get_run(run.run_id).state == "STAGED"

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(contender, (tmp_path / "one.db", tmp_path / "two.db")))


def test_quarantine_tags_validate_run_and_preserve_version(tmp_path):
    with session(tmp_path / "warehouse.db") as pub:
        relation = pub.store.connection.sql("SELECT NULL AS id")
        predicate = NullCheck(table="main.source", column="id").violation_predicate()
        tag = pub._tables.tag_row_violations
        run_id = str(uuid4())
        version = "1.0'rc1"
        with pytest.raises(ValueError, match="canonical UUID"):
            tag(relation, {"NullCheck:0": predicate}, run_id.replace("-", ""), version)
        tagged = tag(relation, {"NullCheck:0": predicate}, run_id, version)
        assert tagged.fetchall() == [(None, "NullCheck:0", run_id, version)]


def test_connector_reports_its_engine_version():
    import duckdb

    from skifer_duckdb import DuckDBConnector

    with DuckDBConnector() as connector:
        assert connector.engine_version() == duckdb.__version__
