"""The package imports and exposes a version; nothing else exists yet."""

import importlib


def test_package_imports_and_has_version():
    module = importlib.import_module("skifer_duckdb")
    assert module.__version__ == "0.1.0.dev0"


def test_import_does_not_load_semantic():
    import subprocess
    import sys

    subprocess.run([
        sys.executable, "-c",
        ("import sys; import skifer_duckdb; "
        "from skifer_duckdb import DuckDBConnector; "
        "assert not any(n == 'skifer.semantic' or n.startswith('skifer.semantic.') "
        "for n in sys.modules)"),
    ], check=True)
