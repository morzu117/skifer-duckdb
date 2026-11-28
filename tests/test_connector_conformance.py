"""Run the shared connector contract suite against the distributed connector."""

from skifer.testing import ConnectorConformance

from skifer_duckdb import DuckDBConnector


class TestDuckDBConnectorConformance(ConnectorConformance):
    append_checks_types = True
    joins_caller_transaction = True

    def make_connector(self):
        return DuckDBConnector()
