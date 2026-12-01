import importlib
import sys
import types
from unittest.mock import MagicMock

import pytest

MODULE = "digitalhub_runtime_dbt.utils.configuration"


@pytest.fixture
def configuration(monkeypatch):
    # psycopg2 is installed only with the local extra.
    psycopg2 = types.ModuleType("psycopg2")
    psycopg2.sql = MagicMock()
    monkeypatch.setitem(sys.modules, "psycopg2", psycopg2)
    monkeypatch.delitem(sys.modules, MODULE, raising=False)
    yield importlib.import_module(MODULE)
    sys.modules.pop(MODULE, None)


def test_cleanup_reports_a_connection_error_and_removes_the_directory(configuration, monkeypatch, tmp_path):
    monkeypatch.setattr(configuration, "get_connection", MagicMock(side_effect=ConnectionError("db down")))

    with pytest.raises(RuntimeError, match="environment cleanup"):
        configuration.cleanup(["table"], tmp_path)

    assert not tmp_path.exists()


def test_cleanup_closes_the_connection_when_a_drop_fails(configuration, monkeypatch, tmp_path):
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value.execute.side_effect = ValueError("no table")
    monkeypatch.setattr(configuration, "get_connection", MagicMock(return_value=connection))

    with pytest.raises(RuntimeError, match="environment cleanup"):
        configuration.cleanup(["table"], tmp_path)

    connection.close.assert_called_once_with()
    assert not tmp_path.exists()
