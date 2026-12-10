from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

RUN_KEY = "store://my-project/run/dbt+transform:run/run-id"


@pytest.fixture
def outputs(load):
    return load("digitalhub_runtime_dbt.utils.outputs")


def _result():
    return SimpleNamespace(node=SimpleNamespace(name="out", relation_name='"db"."my-project"."out_vU"'))


def test_validate_results_reports_the_error_of_dbt(outputs):
    run_result = SimpleNamespace(result=None, exception=ValueError("Could not find profile named 'postgres'"))

    with pytest.raises(RuntimeError, match="dbt failed: Could not find profile"):
        outputs.validate_results(run_result, "out", "my-project")


def test_create_dataitem_gives_frictionless_types(outputs, monkeypatch):
    columns = (SimpleNamespace(name="id", type_code=2950), SimpleNamespace(name="address", type_code=869))
    monkeypatch.setattr(outputs, "get_data_sample", MagicMock(return_value=(columns, [("a", "b")], 1)))
    factory = MagicMock()
    monkeypatch.setattr(outputs, "entity_factory", factory)

    outputs.create_dataitem(_result(), "my-project", "U", RUN_KEY)

    params = factory.build_entity_from_params.call_args.kwargs
    assert params["path"] == "sql://db/my-project/out_vU"
    assert params["schema"] == {"fields": [{"name": "id", "type": "string"}, {"name": "address", "type": "string"}]}


def test_create_dataitem_reports_the_original_error(outputs, monkeypatch):
    connection = MagicMock()
    connection.cursor.return_value.__enter__.return_value.execute.side_effect = ValueError("query failed")
    monkeypatch.setattr(outputs, "get_connection", MagicMock(return_value=connection))

    with pytest.raises(RuntimeError) as error:
        outputs.create_dataitem(_result(), "my-project", "U", RUN_KEY)

    assert "Exception: <class 'ValueError'>. Error: ('query failed',)" in str(error.value)
    connection.close.assert_called_once_with()
