"""One DuckDB connection implementing Skifer's three narrow SQL contracts."""

from contextlib import contextmanager
from uuid import uuid4

import duckdb
from skifer.core.capability_matrix import capability
from skifer.core.connector import ColumnInfo, ConnectorCapabilities, ExecutionResult, WriteMode
from skifer.core.sql_compiler import capability_report, compile_select


def _parts(name: str) -> list[str]:
    if not isinstance(name, str) or any(char in name for char in "`\"'"):
        raise ValueError(f"Expected an unquoted relation name: {name!r}")
    parts = name.split(".")
    if not 1 <= len(parts) <= 3 or any(not part.strip() for part in parts):
        raise ValueError(f"Expected one to three non-empty name parts: {name!r}")
    return parts


def _quote_fqn(name: str) -> str:
    """DuckDB's double-quoted identifiers; the only identifier renderer here."""
    return ".".join('"' + part + '"' for part in _parts(name))


class DuckDBConnector:
    """A connection owned by the caller; close it explicitly or use ``with``.

    Query results are native lazy DuckDB relations, valid while this connection
    remains open. Raw SQL is executed as supplied; pipeline capabilities are
    checked by the core compiler, and conditions are exposed through ``report``.
    """

    capabilities = ConnectorCapabilities("duckdb", {"overwrite", "append"})

    def __init__(self, path=":memory:", *, default_schema="main", read_only=False):
        if len(_parts(default_schema)) != 1:
            raise ValueError("default_schema must be one unquoted identifier")
        self.default_schema = default_schema
        self.connection = duckdb.connect(path, read_only=read_only)

    def close(self):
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
            statement_id=str(uuid4()),
            metadata={"dialect": "duckdb"},
        )

    def resolve_fqn(self, name: str) -> str:
        parts = _parts(name)
        return f"{self.default_schema}.{name}" if len(parts) == 1 else name

    def _catalog_parts(self, name):
        parts = _parts(self.resolve_fqn(name))
        if len(parts) == 2:
            catalog = self.connection.execute("SELECT current_database()").fetchone()[0]
            return [catalog, *parts]
        return parts

    def table_exists(self, fqn: str) -> bool:
        return self.connection.execute(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
            "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?)",
            self._catalog_parts(fqn),
        ).fetchone()[0]

    def columns(self, fqn: str) -> list[ColumnInfo]:
        rows = self.connection.execute(
            "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_catalog = ? AND table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            self._catalog_parts(fqn),
        ).fetchall()
        return [ColumnInfo(name, dtype, nullable == "YES") for name, dtype, nullable in rows]

    @contextmanager
    def _transaction(self):
        self.connection.execute("BEGIN")
        try:
            yield
            self.connection.execute("COMMIT")
        except BaseException:
            self.connection.execute("ROLLBACK")
            raise

    def create_or_replace_view(self, fqn: str, select_sql: str) -> None:
        target = _quote_fqn(self.resolve_fqn(fqn))
        with self._transaction():
            self.connection.execute(f"CREATE OR REPLACE VIEW {target} AS {select_sql}")

    def write_table(self, fqn: str, select_sql: str, mode: WriteMode) -> None:
        if mode not in self.capabilities.writes:
            raise ValueError(f"Unsupported write mode {mode!r}; expected {self.capabilities.writes}")
        target = _quote_fqn(self.resolve_fqn(fqn))
        with self._transaction():
            if mode == "append":
                if not self.table_exists(fqn):
                    raise ValueError(f"Cannot append: table {fqn!r} does not exist")
                self.connection.execute(f"INSERT INTO {target} {select_sql}")
            else:
                self.connection.execute(f"CREATE OR REPLACE TABLE {target} AS {select_sql}")

    def capability(self, key):
        return capability("duckdb", key)

    def report(self, parsed):
        return capability_report(parsed, "duckdb")

    def compile(self, parsed) -> str:
        return compile_select(parsed, resolve_table=self.resolve_fqn, dialect="duckdb")

    def execute_schema(self, parsed) -> ExecutionResult:
        return self.execute_sql_with_metadata(self.compile(parsed))

    def publish_schema(self, parsed, fqn, mode) -> None:
        self.write_table(fqn, self.compile(parsed), mode)
