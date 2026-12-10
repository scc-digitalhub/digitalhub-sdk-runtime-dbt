import importlib
import sys
import types
from unittest.mock import MagicMock

import pytest

PACKAGES = ("digitalhub_runtime_dbt.utils", "digitalhub_runtime_dbt.runtimes")


@pytest.fixture
def load(monkeypatch):
    """Import dbt runtime modules with a fake psycopg2, which is installed only with the local extra."""
    psycopg2 = types.ModuleType("psycopg2")
    psycopg2.sql = MagicMock()
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2)
    for name in [name for name in sys.modules if name.startswith(PACKAGES)]:
        monkeypatch.delitem(sys.modules, name)
    yield importlib.import_module
    for name in [name for name in sys.modules if name.startswith(PACKAGES)]:
        del sys.modules[name]
