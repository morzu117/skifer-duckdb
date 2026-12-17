"""One DuckDB connection implementing Skifer's three narrow SQL contracts."""

from contextlib import contextmanager, suppress

import duckdb
from skifer.core import pipeline
from skifer.core.capability_matrix import capability
from skifer.core.connector import ColumnInfo, ConnectorCapabilities, ExecutionResult, WriteMode


def _parts(name: str) -> list[str]:
    if not isinstance(name, str) or any(char in name for char in "`\"'[]"):
        raise ValueError(f"Expected an unquoted relation name: {name!r}")
    parts = name.split(".")
    if not 1 <= len(parts) <= 3 or any(not part.strip() for part in parts):
        raise ValueError(f"Expected one to three non-empty name parts: {name!r}")
    return parts


def _quote_fqn(name: str) -> str:
    """DuckDB's double-quoted identifiers; the only identifier renderer here."""
    return ".".join('"' + part + '"' for part in _parts(name))


class DuckDBConnector:
    """Own a new connection, or borrow one supplied by the caller.

    ``close()`` and ``with`` close only connections created by this connector.

    Query results are native lazy DuckDB relations, valid while this connection
    remains open. Raw SQL is executed as supplied; pipeline capabilities are
    checked by the core compiler, and conditions are exposed through ``report``.
    """

    capabilities = ConnectorCapabilities("duckdb", {"overwrite", "append"})

    def engine_version(self) -> str:
        """Plan 51.15: the execution engine version bound into an Atlas certificate."""
        return duckdb.__version__

    def __init__(self, path=":memory:", *, connection=None, default_schema="main", read_only=False):
        if connection is not None:
            if not isinstance(connection, duckdb.DuckDBPyConnection):
                raise ValueError("connection must be a duckdb.DuckDBPyConnection")
            if path != ":memory:" or read_only:
                raise ValueError("With connection=, leave path=':memory:' and read_only=False")
        if len(_parts(default_schema)) != 1:
            raise ValueError("default_schema must be one unquoted identifier")
        self.default_schema = default_schema
        self._owns_connection = connection is None
        self.connection = connection if connection is not None else duckdb.connect(
            path, read_only=read_only,
        )

    def close(self):
        if self._owns_connection:
            self.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def execute_sql(self, sql):
        """Return connection.sql's native relation (None for statements without a result)."""
        return self.connection.sql(sql)

    def execute_sql_with_metadata(self, sql) -> ExecutionResult:
        return ExecutionResult(
            dataframe=self.execute_sql(sql),
            statement_id=None,
            metadata={"dialect": "duckdb"},
        )

    def _execute_all(self, sql, parameters=None):
        """Execute internal SQL and consume its result before returning."""
        if parameters is None:
            return self.connection.execute(sql).fetchall()
        return self.connection.execute(sql, parameters).fetchall()

    def fetch_rows(self, result, limit: int) -> list[dict]:
        if limit < 0:
            raise ValueError("limit must be non-negative")
        if result is None:
            return []
        read_error = None
        try:
            columns = list(result.columns)
            duplicates = sorted({name for name in columns if columns.count(name) > 1})
            if duplicates:
                raise ValueError(f"Duplicate result columns: {duplicates}; use unique aliases")
            return [
                dict(zip(columns, row, strict=True))
                for row in result.limit(limit).fetchall()
            ]
        except BaseException as exc:
            read_error = exc
            raise
        finally:
            try:
                result.close()
            except BaseException:
                if read_error is None:
                    raise

    def resolve_fqn(self, name: str) -> str:
        parts = _parts(name)
        return f"{self.default_schema}.{name}" if len(parts) == 1 else name

    def _catalog_parts(self, name):
        parts = _parts(self.resolve_fqn(name))
        if len(parts) == 2:
            catalog = self._execute_all("SELECT current_database()")[0][0]
            return [catalog, *parts]
        return parts

    def table_exists(self, fqn: str) -> bool:
        return self._execute_all(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
            "WHERE lower(table_catalog) = lower(?) AND lower(table_schema) = lower(?) "
            "AND lower(table_name) = lower(?))",
            self._catalog_parts(fqn),
        )[0][0]

    def columns(self, fqn: str) -> list[ColumnInfo]:
        rows = self._execute_all(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE lower(table_catalog) = lower(?) AND lower(table_schema) = lower(?) "
            "AND lower(table_name) = lower(?) "
            "ORDER BY ordinal_position",
            self._catalog_parts(fqn),
        )
        if not rows:
            raise LookupError(f"Relation {self.resolve_fqn(fqn)!r} does not exist")
        return [ColumnInfo(name, dtype, nullable == "YES") for name, dtype, nullable in rows]

    @contextmanager
    def _transaction(self):
        # A nested BEGIN aborts DuckDB's active transaction. Probe its ID instead:
        # autocommit uses a fresh ID per statement; an explicit transaction keeps it.
        first = self._execute_all("SELECT current_transaction_id()")[0][0]
        second = self._execute_all("SELECT current_transaction_id()")[0][0]
        if first == second:
            # The caller owns the active transaction and must perform any recovery.
            yield
            return
        self._execute_all("BEGIN")
        try:
            yield
            self._execute_all("COMMIT")
        except BaseException:
            # Preserve the original write/commit failure even if rollback fails.
            with suppress(BaseException):
                self._execute_all("ROLLBACK")
            raise

    def _validate_select(self, select_sql):
        try:
            statements = self.connection.extract_statements(select_sql)
        except duckdb.Error as exc:
            raise ValueError("Provide exactly one valid SELECT statement") from exc
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise ValueError("Provide exactly one SELECT statement; no additional statements")

    def create_or_replace_view(self, fqn: str, select_sql: str) -> None:
        self._validate_select(select_sql)
        target = _quote_fqn(self.resolve_fqn(fqn))
        with self._transaction():
            self._execute_all(f"CREATE OR REPLACE VIEW {target} AS {select_sql}")

    def write_table(self, fqn: str, select_sql: str, mode: WriteMode) -> None:
        if mode not in self.capabilities.writes:
            raise ValueError(f"Unsupported write mode {mode!r}; expected {self.capabilities.writes}")
        self._validate_select(select_sql)
        target = _quote_fqn(self.resolve_fqn(fqn))
        if mode == "append":
            table_rows = self._execute_all(
                "SELECT table_type FROM information_schema.tables "
                "WHERE lower(table_catalog) = lower(?) AND lower(table_schema) = lower(?) "
                "AND lower(table_name) = lower(?)",
                self._catalog_parts(fqn),
            )
            if not table_rows:
                raise ValueError(f"Cannot append: table {fqn!r} does not exist; create it first")
            table = table_rows[0]
            if table[0] != "BASE TABLE":
                raise ValueError(f"Cannot append to {fqn!r}: use a base table, not a view")
            source_columns = self._execute_all(f"DESCRIBE {select_sql}")
            names = [row[0].lower() for row in source_columns]
            duplicates = sorted({name for name in names if names.count(name) > 1})
            if duplicates:
                raise ValueError(f"Duplicate SELECT columns: {duplicates}; use unique aliases")
            columns = self.columns(fqn)
            target_names = {column.name.lower() for column in columns}
            missing = sorted(target_names - set(names))
            extra = sorted(set(names) - target_names)
            if missing or extra:
                raise ValueError(
                    f"Append columns must match table {fqn!r}: missing {missing}, extra {extra}; "
                    "select exactly the table columns"
                )
            source_types = dict(zip(names, (row[1] for row in source_columns), strict=True))
            for column in columns:
                source_type = source_types[column.name.lower()]
                if column.type != source_type:
                    raise ValueError(
                        f"Column {column.name!r}: table type {column.type}, "
                        f"SELECT type {source_type}; cast explicitly in the SELECT"
                    )
            # BY NAME preserves the exact-schema contract without nesting SELECT SQL. DuckDB 2
            # keeps a trailing semicolon in relation.sql_query(), which cannot be nested.
            statement = f"INSERT INTO {target} BY NAME {select_sql}"
        else:
            statement = f"CREATE OR REPLACE TABLE {target} AS {select_sql}"
        with self._transaction():
            self._execute_all(statement)

    def capability(self, key):
        return capability("duckdb", key)

    def report(self, parsed):
        return pipeline.report(parsed, self)

    def compile(self, parsed) -> str:
        return pipeline.compile(parsed, self)

    def execute_schema(self, parsed) -> ExecutionResult:
        return pipeline.execute(parsed, self)

    def publish_schema(self, parsed, fqn, mode) -> None:
        pipeline.publish(parsed, self, fqn, mode)
