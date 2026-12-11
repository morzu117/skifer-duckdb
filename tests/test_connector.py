import duckdb
import pytest
from skifer.core.capability_matrix import capability
from skifer.core.connector import (
    CatalogContract,
    ColumnInfo,
    ExecutionContract,
    ExecutionResult,
    PublicationContract,
    RowsContract,
)
from skifer.core.ir import parse_to_ir
from skifer.core.pipeline import PublicationRefused
from skifer.core.schema_loader import parse_schema
from skifer.core.sql_compiler import SqlCompilationError

from skifer_duckdb import DuckDBConnector
from skifer_duckdb import connector as connector_module

DUCKDB_MAJOR = int(duckdb.__version__.split(".")[0])


@pytest.fixture
def connector():
    with DuckDBConnector() as connector:
        yield connector


def test_contracts_and_metadata(connector):
    for contract in (ExecutionContract, RowsContract, CatalogContract, PublicationContract):
        assert isinstance(connector, contract)
    result = connector.execute_sql_with_metadata("SELECT 42 AS answer")
    assert isinstance(result, ExecutionResult)
    assert isinstance(result.dataframe, duckdb.DuckDBPyRelation)
    assert result.dataframe.columns == ["answer"]
    assert result.dataframe.fetchall() == [(42,)]
    assert result.statement_id is None
    assert result.metadata == {"dialect": "duckdb"}
    assert connector.fetch_rows(connector.execute_sql("SELECT 1 AS id"), 1) == [{"id": 1}]
    assert connector.execute_sql("SELECT 2").fetchall() == [(2,)]


def test_fetch_rows_bounds_empty_results_and_releases_relation(connector):
    result = connector.execute_sql("SELECT * FROM range(3) AS rows(id)")

    assert connector.fetch_rows(result, 2) == [{"id": 0}, {"id": 1}]
    if DUCKDB_MAJOR == 1:
        with pytest.raises(duckdb.InvalidInputException, match="result closed"):
            result.fetchall()
    else:
        # DuckDB 2 relations are declarative and rerun after close().
        assert result.fetchall() == [(0,), (1,), (2,)]
    assert connector.execute_sql("SELECT 42").fetchall() == [(42,)]
    assert connector.fetch_rows(connector.execute_sql("SELECT 1 AS id"), 0) == []
    with pytest.raises(ValueError, match="non-negative"):
        connector.fetch_rows(connector.execute_sql("SELECT 1 AS id"), -1)
    assert connector.fetch_rows(connector.execute_sql("CREATE TABLE empty_result (id INTEGER)"), 1) == []


def test_fetch_rows_refuses_duplicate_column_names_and_releases_relation(connector):
    result = connector.execute_sql("SELECT 1 AS duplicate, 2 AS duplicate")

    with pytest.raises(
        ValueError,
        match=r"Duplicate result columns: \['duplicate'\]; use unique aliases",
    ):
        connector.fetch_rows(result, 1)
    if DUCKDB_MAJOR == 1:
        with pytest.raises(duckdb.InvalidInputException, match="result closed"):
            result.fetchall()
    else:
        assert result.fetchall() == [(1, 2)]
    assert connector.execute_sql("SELECT 42").fetchall() == [(42,)]


@pytest.mark.parametrize("name,expected", [
    ("orders", "main.orders"), ("sales.orders", "sales.orders"),
    ("memory.sales.orders", "memory.sales.orders"),
])
def test_resolve(connector, name, expected):
    assert connector.resolve_fqn(name) == expected


@pytest.mark.parametrize(
    "name", ["a.b.c.d", 'a."b"', "`orders`", "[orders]", "a'b", "", "a..b"]
)
def test_invalid_names(connector, name):
    for operation in (connector.resolve_fqn, connector.table_exists, connector.columns):
        with pytest.raises(ValueError):
            operation(name)
    with pytest.raises(ValueError):
        connector.write_table(name, "SELECT 1", "overwrite")
    with pytest.raises(ValueError):
        connector.create_or_replace_view(name, "SELECT 1")


def test_catalog_and_quoted_identifiers(connector):
    connector.execute_sql('CREATE TABLE "odd table" (id INTEGER NOT NULL, "select" VARCHAR)')
    assert connector.table_exists("odd table")
    assert connector.table_exists("memory.main.odd table")
    assert connector.columns("odd table") == [
        ColumnInfo("id", "INTEGER", False), ColumnInfo("select", "VARCHAR", True),
    ]
    assert not connector.table_exists("missing")
    with pytest.raises(LookupError, match="main.missing"):
        connector.columns("missing")
    connector.write_table("select", "SELECT 1 AS id", "overwrite")
    connector.write_table("select", "SELECT 2 AS id", "append")
    assert connector.execute_sql('SELECT * FROM "select" ORDER BY id').fetchall() == [(1,), (2,)]


def test_default_schema_and_connection_lifecycle(tmp_path):
    path = str(tmp_path / "data.duckdb")
    with DuckDBConnector(path, default_schema="sales") as writer:
        writer.execute_sql("CREATE SCHEMA sales")
        writer.write_table("orders", "SELECT 1 AS id", "overwrite")
        assert writer.resolve_fqn("orders") == "sales.orders"
        assert writer.table_exists("orders")
    with pytest.raises(duckdb.ConnectionException):
        writer.execute_sql("SELECT 1")
    with DuckDBConnector(path, default_schema="sales", read_only=True) as reader:
        assert reader.execute_sql("SELECT * FROM sales.orders").fetchall() == [(1,)]
        with pytest.raises(duckdb.InvalidInputException):
            reader.write_table("orders", "SELECT 2 AS id", "overwrite")
    with pytest.raises(ValueError):
        DuckDBConnector(default_schema="a.b")


def test_writes_and_views(connector):
    connector.write_table("orders", "SELECT 1 AS id", "overwrite")
    connector.write_table("orders", "SELECT 2 AS id", "append")
    assert connector.execute_sql("SELECT * FROM orders ORDER BY id").fetchall() == [(1,), (2,)]
    connector.write_table("orders", "SELECT 3 AS id", "overwrite")
    connector.create_or_replace_view("summary", "SELECT * FROM orders")
    assert connector.execute_sql("SELECT * FROM summary").fetchall() == [(3,)]
    connector.create_or_replace_view("summary", "SELECT id + 1 AS id FROM orders")
    assert connector.execute_sql("SELECT * FROM summary").fetchall() == [(4,)]
    assert connector.table_exists("summary")


def test_mode_refused_before_any_execution(connector, monkeypatch):
    class NeverExecute:
        def __getattr__(self, name):
            pytest.fail(f"Unexpected connection access: {name}")
    with monkeypatch.context() as patch:
        patch.setattr(connector, "connection", NeverExecute())
        with pytest.raises(ValueError, match="Unsupported write mode"):
            connector.write_table("orders", "SELECT 1", "upsert")


def test_append_missing_is_explicit_and_recovers(connector):
    with pytest.raises(ValueError, match="does not exist"):
        connector.write_table("missing", "SELECT 1", "append")
    assert not connector.table_exists("missing")
    connector.write_table("missing", "SELECT 1", "overwrite")


def test_failed_write_rolls_back(connector):
    connector.execute_sql("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
    connector.write_table("orders", "SELECT 1 AS id", "append")
    with pytest.raises(duckdb.ConstraintException):
        connector.write_table("orders", "SELECT * FROM (VALUES (2), (3), (1)) AS t(id)", "append")
    assert connector.execute_sql("SELECT * FROM orders").fetchall() == [(1,)]
    connector.write_table("orders", "SELECT 2 AS id", "append")
    assert connector.execute_sql("SELECT * FROM orders ORDER BY id").fetchall() == [(1,), (2,)]


@pytest.mark.parametrize("operation", ["overwrite", "append", "view"])
@pytest.mark.parametrize("sql", ["SELECT 1; DROP TABLE x", "SELECT 1; COMMIT", "DROP TABLE x", ""])
def test_single_select_required(connector, operation, sql):
    connector.write_table("x", "SELECT 42 AS id", "overwrite")
    with pytest.raises(ValueError, match="exactly one SELECT"):
        if operation == "view":
            connector.create_or_replace_view("v", sql)
        else:
            connector.write_table("x", sql, operation)
    assert connector.execute_sql("SELECT * FROM x").fetchall() == [(42,)]
    assert not connector.table_exists("v")


def test_trailing_semicolon(connector):
    connector.write_table("orders", "SELECT 1 AS id;", "overwrite")
    connector.write_table("orders", "SELECT 2 AS id; -- trailing comment", "append")
    connector.create_or_replace_view("v", "SELECT * FROM orders;")
    assert connector.execute_sql("SELECT * FROM v ORDER BY id").fetchall() == [(1,), (2,)]


def test_append_by_name_and_case_insensitive_catalog(connector):
    connector.write_table("orders", "SELECT 1 AS a, 2 AS b", "overwrite")
    assert connector.table_exists("Orders")
    assert connector.table_exists("MEMORY.MAIN.ORDERS")
    assert connector.columns("ORDERS") == [
        ColumnInfo("a", "INTEGER", True), ColumnInfo("b", "INTEGER", True),
    ]
    connector.write_table("Orders", "SELECT 20 AS B, 10 AS A", "append")
    assert connector.execute_sql("SELECT * FROM orders ORDER BY a").fetchall() == [(1, 2), (10, 20)]


def test_append_struct_and_list_types(connector):
    connector.execute_sql(
        "CREATE TABLE nested (payload STRUCT(id INTEGER, label VARCHAR), scores INTEGER[])"
    )

    connector.write_table(
        "nested",
        "SELECT {'id': 1, 'label': 'one'}::STRUCT(id INTEGER, label VARCHAR) AS payload, "
        "[10, 20]::INTEGER[] AS scores",
        "append",
    )

    assert connector.execute_sql("SELECT * FROM nested").fetchall() == [
        ({"id": 1, "label": "one"}, [10, 20]),
    ]


def test_append_with_cte(connector):
    connector.execute_sql("CREATE TABLE orders (id INTEGER, label VARCHAR)")

    connector.write_table(
        "orders",
        "WITH batch AS (SELECT 2::INTEGER AS id, 'two'::VARCHAR AS label) "
        "SELECT label, id FROM batch",
        "append",
    )

    assert connector.execute_sql("SELECT * FROM orders").fetchall() == [(2, "two")]


def test_append_refuses_different_nested_type(connector):
    connector.execute_sql(
        "CREATE TABLE nested (payload STRUCT(id INTEGER, label VARCHAR), scores INTEGER[])"
    )

    with pytest.raises(
        ValueError,
        match=r"payload.*table type STRUCT.*SELECT type STRUCT.*cast explicitly",
    ):
        connector.write_table(
            "nested",
            "SELECT {'id': 1, 'label': 'one'}::STRUCT(id BIGINT, label VARCHAR) AS payload, "
            "[10, 20]::INTEGER[] AS scores",
            "append",
        )
    assert connector.execute_sql("SELECT * FROM nested").fetchall() == []


@pytest.mark.parametrize("sql,message", [
    ("SELECT 3 AS a", r"missing \['b'\], extra \[\]"),
    ("SELECT 3 AS a, 4 AS b, 5 AS c", r"missing \[\], extra \['c'\]"),
    ("SELECT 3 AS a, 4 AS A", "Duplicate SELECT columns.*a"),
    ("SELECT 2.7::DOUBLE AS a, 4 AS b", "a.*table type INTEGER.*SELECT type DOUBLE.*cast explicitly"),
])
def test_append_schema_refused_before_mutation(connector, monkeypatch, sql, message):
    connector.write_table("orders", "SELECT 1 AS a, 2 AS b", "overwrite")
    with monkeypatch.context() as patch:
        patch.setattr(connector, "_transaction", lambda: pytest.fail("Started a write"))
        with pytest.raises(ValueError, match=message):
            connector.write_table("orders", sql, "append")
    assert connector.execute_sql("SELECT * FROM orders").fetchall() == [(1, 2)]


def test_append_to_view_refused(connector):
    connector.create_or_replace_view("v", "SELECT 1 AS id")
    with pytest.raises(ValueError, match="base table.*view"):
        connector.write_table("v", "SELECT 2 AS id", "append")
    assert connector.execute_sql("SELECT * FROM v").fetchall() == [(1,)]


@pytest.mark.parametrize("finish,exists", [("ROLLBACK", False), ("COMMIT", True)])
@pytest.mark.parametrize("operation", ["overwrite", "append", "view"])
def test_caller_owns_transaction(connector, finish, exists, operation):
    connector.execute_sql("BEGIN")
    if operation == "view":
        connector.create_or_replace_view("orders", "SELECT 1 AS id")
    else:
        if operation == "append":
            connector.execute_sql("CREATE TABLE orders (id INTEGER)")
        connector.write_table("orders", "SELECT 1 AS id", operation)
    connector.execute_sql(finish)
    assert connector.table_exists("orders") is exists


def test_caller_owns_failed_transaction(connector):
    connector.execute_sql("BEGIN")
    connector.execute_sql("CREATE TABLE marker (id INTEGER)")
    with pytest.raises(duckdb.BinderException):
        connector.write_table("orders", "SELECT missing", "overwrite")
    if DUCKDB_MAJOR == 1:
        # A connector rollback would have removed the caller's earlier table.
        assert connector.table_exists("marker")
    else:
        # DuckDB 2 aborts an explicit transaction after a binding error; the connector still
        # leaves rollback and recovery to the caller instead of rolling it back implicitly.
        with pytest.raises(duckdb.TransactionException, match="transaction is aborted"):
            connector.table_exists("marker")
    connector.execute_sql("ROLLBACK")
    assert not connector.table_exists("marker")


def test_rollback_failure_preserves_original_exception(connector, monkeypatch):
    original = RuntimeError("original write failure")
    statements = []
    connection = connector.connection

    class FailedRollback:
        def execute(self, sql):
            statements.append(sql)
            if sql == "ROLLBACK":
                raise duckdb.TransactionException("no active transaction")
            return connection.execute(sql)

    monkeypatch.setattr(connector, "connection", FailedRollback())
    with pytest.raises(RuntimeError) as exc, connector._transaction():
        raise original
    assert exc.value is original
    assert statements[-2:] == ["BEGIN", "ROLLBACK"]


def test_borrowed_connection_stays_open():
    connection = duckdb.connect()
    try:
        with DuckDBConnector(connection=connection) as connector:
            assert connector.connection is connection
            connector.close()
            connector.write_table("orders", "SELECT 1 AS id", "overwrite")
        assert connection.sql("SELECT * FROM orders").fetchall() == [(1,)]
    finally:
        connection.close()


@pytest.mark.parametrize("kwargs", [{"path": "other.duckdb"}, {"read_only": True}])
def test_borrowed_connection_rejects_connection_options(kwargs):
    connection = duckdb.connect()
    try:
        with pytest.raises(ValueError, match="With connection="):
            DuckDBConnector(connection=connection, **kwargs)
        assert connection.sql("SELECT 1").fetchall() == [(1,)]
    finally:
        connection.close()


def test_owned_connection_closed_explicitly():
    connector = DuckDBConnector()
    connector.close()
    with pytest.raises(duckdb.ConnectionException):
        connector.execute_sql("SELECT 1")


def test_compile_execute_publish_and_core_capabilities(connector):
    connector.write_table("orders", "SELECT 'fr' AS country", "overwrite")
    parsed = parse_to_ir(parse_schema('''
        tables: [{name: orders, alias: ord}]
        select_final: [[country, country, [upper]]]
    '''))
    assert '"main"."orders"' in connector.compile(parsed)
    assert connector.report(parsed) == {"op:upper": capability("duckdb", "op:upper")}
    assert connector.execute_schema(parsed).dataframe.fetchall() == [("FR",)]
    connector.publish_schema(parsed, "result", "overwrite")
    assert connector.execute_sql("SELECT * FROM result").fetchall() == [("FR",)]
    assert connector.capability("op:expr") is capability("duckdb", "op:expr")
    assert connector.capability("op:expr").kind == "refused"
    with pytest.raises(KeyError):
        connector.capability("op:unknown")
    refused = parse_to_ir({
        "tables": [{"name": "orders", "alias": "ord"}],
        "select_final": [["country", "country", ["expr:upper(country)"]]],
    })
    with pytest.raises(SqlCompilationError, match="expr: operation is disabled"):
        connector.compile(refused)


def test_pipeline_methods_delegate_to_shared_orchestration(connector, monkeypatch):
    parsed = object()
    result = ExecutionResult(dataframe=object())
    calls = []

    monkeypatch.setattr(
        connector_module.pipeline,
        "report",
        lambda value, backend: calls.append(("report", value, backend)) or {"shared": True},
    )
    monkeypatch.setattr(
        connector_module.pipeline,
        "compile",
        lambda value, backend: calls.append(("compile", value, backend)) or "SELECT shared",
    )
    monkeypatch.setattr(
        connector_module.pipeline,
        "execute",
        lambda value, backend: calls.append(("execute", value, backend)) or result,
    )
    monkeypatch.setattr(
        connector_module.pipeline,
        "publish",
        lambda value, backend, fqn, mode: calls.append(
            ("publish", value, backend, fqn, mode)
        ),
    )

    assert connector.report(parsed) == {"shared": True}
    assert connector.compile(parsed) == "SELECT shared"
    assert connector.execute_schema(parsed) is result
    assert connector.publish_schema(parsed, "result", "overwrite") is None
    assert calls == [
        ("report", parsed, connector),
        ("compile", parsed, connector),
        ("execute", parsed, connector),
        ("publish", parsed, connector, "result", "overwrite"),
    ]


@pytest.mark.parametrize(
    ("declaration", "message"),
    [
        (
            "data_product: {id: finance.orders, version: 1.0.0, owner: finance}",
            "SkiferEngine",
        ),
        ("sink: {type: postgres}", "sink type 'postgres'"),
        ("materialization: materialized_view", "materialization type 'table'"),
    ],
)
def test_publish_schema_enforces_shared_publication_scope(connector, declaration, message):
    parsed = parse_to_ir(parse_schema(f"""
        tables: [{{name: orders, alias: ord}}]
        select_final: [[id, id]]
        {declaration}
    """))

    with pytest.raises(PublicationRefused, match=message):
        connector.publish_schema(parsed, "result", "overwrite")
