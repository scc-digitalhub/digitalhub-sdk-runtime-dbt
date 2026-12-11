from types import SimpleNamespace
from unittest.mock import MagicMock


def test_materialize_dataitem_writes_the_table_without_saving_a_dataitem(load, monkeypatch):
    module = load("digitalhub_runtime_dbt.utils.inputs")
    store = MagicMock()
    monkeypatch.setattr(module, "get_store", MagicMock(return_value=store))
    monkeypatch.setattr(module, "get_creds", lambda: ("host", "5432", "user", "password", "db"))
    df = object()
    dataitem = SimpleNamespace(name="source", id="abc", as_df=lambda: df)

    assert module.materialize_dataitem(dataitem, "input", "my-project") == "input_vabc"

    store.write_df.assert_called_once_with(df, "sql://db/my-project/input_vabc", if_exists="replace")
