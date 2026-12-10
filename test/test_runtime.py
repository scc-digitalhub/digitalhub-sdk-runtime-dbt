from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest


@pytest.fixture
def runtime(load, monkeypatch, tmp_path):
    module = load("digitalhub_runtime_dbt.runtimes.runtime")
    monkeypatch.setattr(module.RuntimeDbt, "_working_dir", lambda self, name: tmp_path / name)
    monkeypatch.setattr(module.RuntimeDbt, "_validate_task", lambda self, run: "transform")
    monkeypatch.setattr(module, "cleanup", MagicMock())
    return module


def _run(outputs):
    spec = SimpleNamespace(inputs={"input": {"kind": "table"}}, outputs=outputs, source={"code": "SELECT 1"})
    return SimpleNamespace(spec=spec, project="my-project", key="store://my-project/run/dbt+transform:run/run-id")


def test_run_checks_the_output_table_before_the_inputs(runtime, monkeypatch):
    collect_inputs = MagicMock()
    monkeypatch.setattr(runtime.RuntimeDbt, "_collect_inputs", collect_inputs)

    with pytest.raises(RuntimeError, match="output_table"):
        runtime.RuntimeDbt("my-project").run(_run(outputs={}))

    collect_inputs.assert_not_called()


def test_run_cleans_up_when_dbt_fails(runtime, monkeypatch, tmp_path):
    monkeypatch.setattr(runtime.RuntimeDbt, "_collect_inputs", MagicMock())
    monkeypatch.setattr(runtime.RuntimeDbt, "_configure_execution", MagicMock())
    monkeypatch.setattr(runtime, "transform", MagicMock(side_effect=ValueError("dbt down")))

    with pytest.raises(RuntimeError, match="dbt down"):
        runtime.RuntimeDbt("my-project").run(_run(outputs={"output_table": "out"}))

    runtime.cleanup.assert_called_once_with([], "my-project", tmp_path / "tmp")
