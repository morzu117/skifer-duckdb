"""Thin construction of the core semantic runtime with DuckDB SQL rendering."""

from typing import TYPE_CHECKING

from .connector import DuckDBConnector, _parts

if TYPE_CHECKING:
    from skifer.semantic.semantic import SemanticEngine


class _CatalogBackend:
    """Bind the engine's explicit catalog when Skifer delegates FQN resolution."""

    def __init__(self, connector, catalog):
        if len(_parts(catalog)) != 1:
            raise ValueError("catalog must be one unquoted identifier")
        self.connector = connector
        self.catalog = catalog

    def resolve_fqn(self, name):
        resolved = self.connector.resolve_fqn(name)
        return f"{self.catalog}.{resolved}" if len(_parts(resolved)) == 2 else resolved

    def __getattr__(self, name):
        return getattr(self.connector, name)


def semantic_engine(
    models_dir,
    connector=None,
    *,
    catalog=None,
    environment="DEV",
    config=None,
    certification_store=None,
) -> "SemanticEngine":
    """Build a catalog-first runtime; models stay lazy as in the core.

    With catalog=None, ``table: main.orders`` stays a two-part name. Passing
    catalog="memory" resolves it as ``memory.main.orders`` for an in-memory
    database. The caller owns the connection; prefer an explicit connector in a
    context manager (an implicitly created one is accessible via engine.core._get_backend()).
    """
    try:
        from skifer.semantic.semantic import SemanticEngine
    except ModuleNotFoundError as exc:
        if not (exc.name or "").startswith("skifer.semantic"):
            raise
        raise ModuleNotFoundError(
            "semantic_engine requires the semantic extra: "
            "pip install 'skifer-duckdb[semantic]'",
            name=exc.name,
        ) from exc

    backend = connector or DuckDBConnector()
    return SemanticEngine.from_backend(
        _CatalogBackend(backend, catalog) if catalog is not None else backend,
        models_dir=models_dir,
        dialect="duckdb",
        catalog=catalog,
        environment=environment,
        config=config,
        certification_store=certification_store,
    )
