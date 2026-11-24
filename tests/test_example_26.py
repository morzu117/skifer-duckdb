from decimal import Decimal
from pathlib import Path

from skifer.core.ir import parse_to_ir
from skifer.core.schema_loader import parse_schema

from skifer_duckdb import DuckDBConnector


def test_portable_example_through_connector():
    # Rows and expected result from Skifer example 26, see fixtures/README.md.
    with DuckDBConnector() as connector:
        connector.execute_sql("CREATE SCHEMA silver")
        connector.write_table("silver.orders", """
            SELECT * FROM (VALUES
                (1, 10, 'fr', 'DONE', 100.00),
                (2, 10, 'fr', 'DONE', 50.00),
                (3, 20, 'de', 'DONE', 20.00),
                (4, 21, 'de', 'DONE', 30.00),
                (5, 30, 'it', 'DONE', 10.00),
                (6, 31, 'it', 'DONE', 15.00),
                (7, 40, 'es', 'DONE', 70.00),
                (8, 11, 'fr', 'PENDING', 999.00),
                (9, 12, 'fr', 'DONE', NULL)
            ) AS orders(order_id, customer_id, country, status, amount)
        """, "overwrite")
        parsed = parse_to_ir(parse_schema(
            (Path(__file__).parent / "fixtures/orders_by_country.yaml").read_text()
        ))
        assert sorted(connector.execute_schema(parsed).dataframe.fetchall()) == [
            ("DE", Decimal("50.00"), 2, 2),
            ("FR", Decimal("150.00"), 2, 1),
            ("IT", Decimal("25.00"), 2, 2),
        ]
