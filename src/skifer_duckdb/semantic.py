"""Thin construction of the core semantic runtime with DuckDB SQL rendering."""

from skifer.semantic.semantic import SemanticEngine

from .connector import DuckDBConnector


def semantic_engine(
    models_dir,
    connector=None,
    *,
    catalog=None,
    environment="DEV",
    config=None,
    certification_store=None,
) -> SemanticEngine:
    """Build a catalog-first runtime; models stay lazy as in the core.

    With catalog=None, ``table: main.orders`` stays a two-part name. Passing
    catalog="memory" resolves it as ``memory.main.orders`` for an in-memory
    database. The caller owns the connection; prefer an explicit connector in a
    context manager (an implicitly created one is accessible via engine.core._get_backend()).
    """
    return SemanticEngine.from_backend(
        connector or DuckDBConnector(),
        models_dir=models_dir,
        dialect="duckdb",
        catalog=catalog,
        environment=environment,
        config=config,
        certification_store=certification_store,
    )
