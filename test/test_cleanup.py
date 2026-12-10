from unittest.mock import MagicMock

import pytest


@pytest.fixture
def configuration(load):
    return load("digitalhub_runtime_dbt.utils.configuration")


def test_cleanup_logs_a_connection_error_and_removes_the_directory(configuration, monkeypatch, tmp_path):
    monkeypatch.setattr(configuration, "get_connection", MagicMock(side_effect=ConnectionError("db down")))
    logger = MagicMock()
    monkeypatch.setattr(configuration, "logger", logger)

    configuration.cleanup(["table"], "my-project", tmp_path)

    logger.exception.assert_called_once()
    assert not tmp_path.exists()


def test_cleanup_closes_the_connection_when_a_drop_fails(configuration, monkeypatch, tmp_path):
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value.execute.side_effect = ValueError("no table")
    monkeypatch.setattr(configuration, "get_connection", MagicMock(return_value=connection))

    configuration.cleanup(["table"], "my-project", tmp_path)

    connection.close.assert_called_once_with()
    assert not tmp_path.exists()


def test_cleanup_drops_the_tables_of_the_project_schema(configuration, monkeypatch, tmp_path):
    monkeypatch.setattr(configuration, "get_connection", MagicMock(return_value=MagicMock()))

    configuration.cleanup(["input_v1"], "my-project", tmp_path)

    configuration.sql.Identifier.assert_called_once_with("my-project", "input_v1")


def test_profile_and_inputs_use_the_project_schema(configuration, monkeypatch, tmp_path):
    creds = ("host", "5432", "user", "password", "digitalhub")
    monkeypatch.setattr(configuration, "get_creds", lambda: creds)

    configuration.generate_dbt_profile_yml(tmp_path, "my-project")
    configuration.generate_inputs_conf(tmp_path, "input", "1", "my-project")

    assert 'schema: "my-project"' in (tmp_path / "profiles.yml").read_text()
    assert (tmp_path / "input_v1.sql").read_text() == 'SELECT * FROM "my-project"."input_v1"'
