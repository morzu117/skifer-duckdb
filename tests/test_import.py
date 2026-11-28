"""The package imports and exposes a version; nothing else exists yet."""

import importlib


def test_package_imports_and_has_version():
    module = importlib.import_module("skifer_duckdb")
    assert module.__version__ == "0.1.0.dev0"


def test_importing_connector_semantic_module_does_not_load_core_semantic():
    import subprocess
    import sys

    subprocess.run([
        sys.executable, "-c",
        ("import sys; import skifer_duckdb; "
        "from skifer_duckdb import DuckDBConnector; "
        "import skifer_duckdb.semantic; "
        "assert not any(n == 'skifer.semantic' or n.startswith('skifer.semantic.') "
        "for n in sys.modules)"),
    ], check=True)


def test_semantic_engine_names_the_required_extra_when_semantic_is_missing():
    import subprocess
    import sys

    subprocess.run([
        sys.executable,
        "-c",
        """
import builtins
from skifer_duckdb.semantic import semantic_engine

original_import = builtins.__import__

def without_semantic(name, *args, **kwargs):
    if name == "skifer.semantic.semantic":
        raise ModuleNotFoundError(name=name)
    return original_import(name, *args, **kwargs)

builtins.__import__ = without_semantic
try:
    semantic_engine(".")
except ModuleNotFoundError as exc:
    assert "pip install 'skifer-duckdb[semantic]'" in str(exc)
else:
    raise AssertionError("semantic_engine accepted a missing semantic extra")
""",
    ], check=True)
