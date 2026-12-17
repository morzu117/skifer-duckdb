"""File-backed, atomic certified publication for the governed Skifer entry."""

import json
from contextlib import contextmanager, suppress
from dataclasses import asdict, replace
from datetime import timedelta
from pathlib import Path
from threading import Lock
from typing import ClassVar
from uuid import UUID, uuid4
from weakref import WeakValueDictionary

import duckdb
from skifer.core import pipeline
from skifer.core.authoring_policy import resolve_allow_raw_sql
from skifer.core.dialect import render
from skifer.core.ir import ParsedSchema

try:
    from skifer.observability import certification_store as records
    from skifer.observability.certified_publisher import (
        ConcurrentPublicationConflict,
        PortablePublicationChecks,
        _committed_predecessor,
        _PromotionStore,
    )
    from skifer.observability.publication import (
        promote_staging,
        stage_dataframe,
        staging_table_for_run,
        start_publication_run,
    )
    from skifer.observability.quarantine import quarantine_staging, validate_reserved_columns
except ModuleNotFoundError as exc:
    if not (exc.name or "").startswith("skifer.observability"):
        raise
    raise ModuleNotFoundError(
        "Certified publication requires pip install 'skifer-duckdb[certified]'",
        name=exc.name,
    ) from exc

from .connector import DuckDBConnector, _parts, _quote_fqn

_REGISTRY = "_skifer_certification"


def _require_idle(connection):
    def transaction_id():
        return connection.execute("SELECT current_transaction_id()").fetchall()[0][0]

    if transaction_id() == transaction_id():
        raise ValueError("Certified publication refuses an active borrowed transaction")


def _database_path(connection):
    return connection.execute(
        "SELECT path FROM duckdb_databases() WHERE database_name = current_database()"
    ).fetchall()[0][0]


@contextmanager
def _transaction(connection):
    _require_idle(connection)
    connection.execute("BEGIN").fetchall()
    try:
        yield
        connection.execute("COMMIT").fetchall()
    except BaseException:
        with suppress(duckdb.Error):
            connection.execute("ROLLBACK").fetchall()
        raise


def _run_locator(run_id):
    """Plan 51.9: the engine reads the promoted run's checks through Certification.run_id."""
    fields = getattr(records.Certification, "__dataclass_fields__", {})
    return {"run_id": run_id} if "run_id" in fields else {}


class DuckDBCertificationStore:
    """Append-only registry. The publisher uses this session for its physical writes too."""

    def __init__(self, path=None, *, connection=None):
        self._owns_connection = connection is None
        if connection is not None:
            if path is not None:
                raise ValueError("Supply either path or connection")
            _require_idle(connection)
            path = _database_path(connection)
        if not path or str(path).startswith(":memory:"):
            raise ValueError("Certified publication requires a persistent DuckDB file")
        self.path = Path(path).resolve()
        self.connection = duckdb.connect(str(self.path)) if connection is None else connection
        self.catalog = self.connection.execute("SELECT current_database()").fetchall()[0][0]

    def close(self):
        if self._owns_connection:
            self.connection.close()

    def _exists(self, table):
        return self.connection.execute(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_catalog = ? "
            "AND table_schema = ? AND table_name = ?)",
            [self.catalog, _REGISTRY, table],
        ).fetchall()[0][0]

    def _ensure_table(self, table):
        # Create registry objects lazily so even the first refused publication writes nothing.
        if not self._exists(table):
            self.connection.execute(f"CREATE SCHEMA IF NOT EXISTS {_REGISTRY}").fetchall()
            self.connection.execute(
                f"CREATE TABLE IF NOT EXISTS {_REGISTRY}.{table} "
                "(id VARCHAR PRIMARY KEY, payload JSON NOT NULL)"
            ).fetchall()

    def _insert(self, table, keys, values, *, update=False):
        self._ensure_table(table)
        conflict = "DO UPDATE SET payload = excluded.payload" if update else "DO NOTHING"
        self.connection.execute(
            f"INSERT INTO {_REGISTRY}.{table} VALUES (?, ?) ON CONFLICT (id) {conflict}",
            [json.dumps(keys), json.dumps(values, default=str)],
        ).fetchall()

    def _select(self, table, filters, *, order="rowid", limit=None):
        if not self._exists(table):
            return []
        predicates = []
        params = []
        for field, value in filters.items():
            expression = f"(payload ->> '{field}')"
            if field in ("dataset", "target_fqn"):
                # DuckDB folds identifier case. Both local FQN spellings name the same target.
                local = (
                    value.split(".", 1)[1]
                    if value.lower().startswith(self.catalog.lower() + ".")
                    and value.count(".") == 2
                    else value
                )
                predicates.append(f"lower({expression}) IN (?, ?)")
                params.extend([local.lower(), f"{self.catalog}.{local}".lower()])
            else:
                predicates.append(f"{expression} = ?")
                params.append(value)
        where = " WHERE " + " AND ".join(predicates) if predicates else ""
        query = f"SELECT payload FROM {_REGISTRY}.{table}{where} ORDER BY {order}"
        if limit is not None and limit >= 0:
            query += " LIMIT ?"
            params.append(limit)
        return [json.loads(row[0]) for row in self.connection.execute(query, params).fetchall()]

    def register_contract(self, definition):
        self._insert(
            "contracts",
            [definition.contract_id, definition.contract_version, definition.definition_hash],
            asdict(definition),
        )

    def get_contract(self, contract_id, version):
        rows = self._select(
            "contracts", {"contract_id": contract_id, "contract_version": version}, limit=2
        )
        if len(rows) > 1:
            raise ValueError(
                f"Contract '{contract_id}' version '{version}' has ambiguous definitions."
            )
        return records._contract_definition_from_row(rows[0]) if rows else None

    def get_contract_by_hash(self, contract_id, definition_hash):
        rows = self._select(
            "contracts", {"contract_id": contract_id, "definition_hash": definition_hash}, limit=1
        )
        return records._contract_definition_from_row(rows[0]) if rows else None

    def append_run_event(self, event):
        self._insert("runs", event.event_id, asdict(event))

    def _events(self, filters, limit):
        rows = self._select(
            "runs",
            filters,
            order="(payload ->> 'occurred_at')::TIMESTAMPTZ DESC, rowid DESC",
            limit=limit,
        )
        return [records._run_event_from_row(row) for row in rows]

    def get_run(self, run_id):
        return next(iter(self._events({"run_id": run_id}, 1)), None)

    def get_latest_promoted(self, dataset):
        return next(iter(self._events({"dataset": dataset, "state": "PROMOTED"}, 1)), None)

    def list_history(self, dataset, limit=50):
        return self._events({"dataset": dataset}, limit)

    def append_check_results(self, results):
        with _transaction(self.connection):
            for result in results:
                self._insert("checks", result.event_id, asdict(result))

    def get_check_results(self, run_id):
        return [
            records._check_result_from_row(row)
            for row in self._select("checks", {"run_id": run_id})
        ]

    def append_validation_record(self, record):
        self._insert("validations", record.event_id, asdict(record))

    def get_validation_records(self, run_id):
        rows = self._select(
            "validations",
            {"run_id": run_id},
            order="(payload ->> 'occurred_at')::TIMESTAMPTZ, rowid",
        )
        return [records._validation_record_from_row(row) for row in rows]

    def get_certification(self, dataset, consumer_class="default"):
        event = self.get_latest_promoted(dataset)
        if event is None:
            return records.Certification(dataset, consumer_class, "UNCERTIFIED", None, None, None)
        passed = not any(
            r.severity == "critical" and r.status in ("FAIL", "ERROR")
            for r in self.get_check_results(event.run_id)
        )
        return records.Certification(
            dataset,
            consumer_class,
            "CERTIFIED",
            event.contract_version,
            event.definition_hash,
            event.occurred_at,
            passed,
            **_run_locator(event.run_id),
        )

    def get_incident(self, incident_id):
        rows = self._select("incidents", {"id": incident_id}, limit=1)
        return records._incident_from_row(rows[0]) if rows else None

    def list_incidents(self, *, status=None, target_fqn=None, limit=50):
        filters = {
            k: v for k, v in {"status": status, "target_fqn": target_fqn}.items() if v is not None
        }
        rows = self._select(
            "incidents", filters, order="(payload ->> 'opened_at')::TIMESTAMPTZ DESC", limit=limit
        )
        return [records._incident_from_row(row) for row in rows]

    def list_open_incidents(self, target_fqn):
        return [
            i
            for i in self.list_incidents(target_fqn=target_fqn, limit=None)
            if i.status != records.IncidentStatus.RESOLVED
        ]

    def get_open_incident(self, target_fqn, check_name):
        return next(
            (i for i in self.list_open_incidents(target_fqn) if i.check_name == check_name), None
        )

    def open_incident(self, incident):
        existing = self.get_open_incident(incident.target_fqn, incident.check_name)
        if existing:
            return existing
        self._insert("incidents", incident.id, asdict(incident))
        return self.get_incident(incident.id)

    def update_incident(self, incident_id, new_status, *, at, assignee=None, root_cause=None):
        current = self.get_incident(incident_id)
        if current is None:
            raise KeyError(incident_id)
        updated = current.transition(new_status, at=at, assignee=assignee, root_cause=root_cause)
        self._insert("incidents", incident_id, asdict(updated), update=True)
        return updated

    def resolve_open_incidents(self, target_fqn, *, root_cause, resolved_at):
        with _transaction(self.connection):
            return [
                self.update_incident(
                    i.id, records.IncidentStatus.RESOLVED, root_cause=root_cause, at=resolved_at
                )
                for i in self.list_open_incidents(target_fqn)
            ]


class _DuckDBPromotionStore(_PromotionStore):
    def append_run_event(self, event):
        # The registry orders history by event time. The successor must sort
        # after its predecessor even when the clock moves backwards.
        if event.state == "PROMOTED":
            previous = self.store.get_latest_promoted(event.dataset)
            if previous and previous.occurred_at >= event.occurred_at:
                event = replace(event, occurred_at=previous.occurred_at + timedelta(microseconds=1))
        super().append_run_event(event)


class _PublicationTables:
    """Physical operations used by Skifer's shared publication state machine."""

    def __init__(self, connector):
        self.connector = connector

    def write_staging(self, relation, fqn):
        schema = ".".join(_parts(fqn)[:-1])
        self.connector._execute_all(f"CREATE SCHEMA IF NOT EXISTS {_quote_fqn(schema)}")
        relation.create(_quote_fqn(fqn))

    def read_staging(self, fqn):
        return self.connector.connection.table(_quote_fqn(fqn))

    def write_table(self, relation, fqn):
        self.connector._execute_all(
            f"CREATE OR REPLACE TABLE {_quote_fqn(fqn)} AS {relation.sql_query()}"
        )

    def drop_staging(self, fqn):
        self.connector._execute_all(f"DROP TABLE IF EXISTS {_quote_fqn(fqn)}")

    def tag_row_violations(self, relation, predicates, run_id, contract_version):
        validate_reserved_columns(column.lower() for column in relation.columns)
        cases = [
            f"CASE WHEN ({render(predicate, 'duckdb')}) THEN '{label}' END"
            for label, predicate in predicates.items()
        ]
        if str(UUID(run_id)) != run_id:
            raise ValueError("Quarantine requires a canonical UUID for run_id")
        return relation.project(
            duckdb.StarExpression(),
            duckdb.SQLExpression(f"concat_ws(',', {', '.join(cases)})").alias("_violations"),
            duckdb.ConstantExpression(run_id).alias("_run_id"),
            duckdb.ConstantExpression(contract_version).alias("_contract_version"),
        )


class DuckDBCertifiedPublisher:
    """One dedicated writer per publisher; pass the source connector as monitor."""

    check_profile = PortablePublicationChecks
    atomic = True
    concurrent_writers = True
    supports_delta_sink = False
    # DuckDB rejects concurrent catalog writes to the same schema/table, even for
    # CREATE IF NOT EXISTS. Serialize staging and registry setup within each file.
    _stage_locks: ClassVar = WeakValueDictionary()
    _stage_locks_guard = Lock()
    staging_schema = "_skifer_staging"
    quarantine_schema = "_skifer_quarantine"

    def __init__(self, connector: DuckDBConnector, *, environment=None):
        self.monitor = connector
        self._stage_store = DuckDBCertificationStore(connection=connector.connection)
        self.store = DuckDBCertificationStore(self._stage_store.path)
        with self._stage_locks_guard:
            self._stage_lock = self._stage_locks.setdefault(self.store.path, Lock())
        self.environment = dict(environment or {})
        self._writer = DuckDBConnector(
            connection=self.store.connection, default_schema=connector.default_schema
        )
        self._tables = _PublicationTables(self._writer)

    def close(self):
        self.store.close()

    def require_store(self, store):
        if type(store) is not DuckDBCertificationStore or store.path != self.store.path:
            raise ValueError(
                "Certified publication requires a DuckDBCertificationStore on the same file"
            )
        _require_idle(self.monitor.connection)
        _require_idle(store.connection)
        for connection in {self.monitor.connection, store.connection, self.store.connection}:
            path = _database_path(connection)
            if not path or Path(path).resolve() != self.store.path:
                raise ValueError("The monitor and registry must use the publisher's DuckDB file")

    def stage(self, source, target_fqn, definition, run_id):
        self.require_store(self.store)
        parts = _parts(target_fqn)
        if len(parts) not in (2, 3) or (
            len(parts) == 3 and parts[0].lower() != self.store.catalog.lower()
        ):
            raise ValueError("Publication target must be in the publisher's DuckDB database")
        if parts[-2].lower() in (self.staging_schema, self.quarantine_schema, _REGISTRY):
            raise ValueError("Publication target uses a publisher-owned schema")
        if not self._writer._execute_all(
            "SELECT 1 FROM information_schema.schemata WHERE catalog_name = ? "
            "AND lower(schema_name) = lower(?)",
            [self.store.catalog, parts[-2]],
        ):
            raise ValueError(
                "Publication target requires an existing schema in the publisher's file"
            )
        with (
            self._stage_lock,
            _transaction(self.monitor.connection),
            self._source_relation(source) as relation,
        ):
            if self._stage_store.get_run(str(UUID(run_id))):
                raise ValueError("Publication run already exists.")
            run = start_publication_run(target_fqn, definition, self._stage_store, run_id)
            # Evidence may be appended concurrently, on independent store sessions.
            for table in ("checks", "validations", "incidents"):
                self._stage_store._ensure_table(table)
            self.monitor._execute_all(
                f"CREATE SCHEMA IF NOT EXISTS {_quote_fqn(self.quarantine_schema)}"
            )
            return stage_dataframe(
                _PublicationTables(self.monitor), run, definition, self._stage_store, relation
            )

    @contextmanager
    def _source_relation(self, source):
        if isinstance(source, ParsedSchema):
            plan = pipeline.preflight(
                source,
                self.monitor,
                action="compile",
                allow_raw_sql=resolve_allow_raw_sql(self.environment),
            )
            if not plan.ok:
                raise ValueError("Certified publication refused: " + "; ".join(plan.blocking))
            yield self.monitor.execute_sql(plan.sql)
        else:
            # Bind the actual relation. Recompiling sql_query() on a different session
            # can silently select a permanent table in place of its temporary namesake.
            name = "_skifer_source_" + uuid4().hex
            self.monitor.connection.register(name, source)
            try:
                yield self.monitor.connection.table(name)
            finally:
                self.monitor.connection.unregister(name)

    def _stored_run(self, run, definition):
        current = self.store.get_run(run.run_id)
        if current is None or (
            current.target_fqn,
            current.staging_fqn,
            current.contract_id,
            current.contract_version,
            current.definition_hash,
        ) != (
            run.target_fqn,
            run.staging_fqn,
            definition.contract_id,
            definition.contract_version,
            definition.definition_hash,
        ):
            raise ValueError("Publication run identity does not match stored validation.")
        return current

    def discard_staging(self, run):
        self.require_store(self.store)
        if run.staging_fqn != staging_table_for_run(run.target_fqn, str(UUID(run.run_id))):
            raise ValueError("Staging table does not belong to this publication run.")
        current = self.store.get_run(run.run_id)
        if current is None or (current.target_fqn, current.staging_fqn) != (
            run.target_fqn,
            run.staging_fqn,
        ):
            raise ValueError("Staging table does not belong to this publication run.")
        self._tables.drop_staging(run.staging_fqn)

    def commit_validated(self, run, validation, expected_previous):
        self.require_store(self.store)
        try:
            with _transaction(self.store.connection):
                current = self._stored_run(run, validation)
                if current.state == "PROMOTED":
                    previous = _committed_predecessor(self.store, current)
                else:
                    latest = self.store.get_latest_promoted(run.target_fqn)
                    previous = latest.run_id if latest else None
                if previous != expected_previous:
                    raise ConcurrentPublicationConflict()
                return promote_staging(
                    self._tables,
                    run,
                    validation,
                    _DuckDBPromotionStore(self.store, expected_previous),
                )
        except duckdb.TransactionException as exc:
            # Both supported drivers expose catalog write conflicts as TransactionException.
            if str(exc).startswith("TransactionContext Error: Catalog write-write conflict "):
                raise ConcurrentPublicationConflict() from exc
            raise

    def quarantine(self, run, definition, results):
        self.require_store(self.store)
        with _transaction(self.store.connection):
            if self._stored_run(run, definition).state != "STAGED":
                raise ValueError("Quarantine requires a staged publication run.")
            return quarantine_staging(self._tables, run, definition, self.store, results)
