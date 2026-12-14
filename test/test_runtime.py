import shutil
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest


@pytest.fixture
def runtime(load, monkeypatch):
    module = load("digitalhub_runtime_dbt.runtimes.runtime")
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


def test_run_cleans_up_when_dbt_fails(runtime, monkeypatch):
    configure = MagicMock()
    monkeypatch.setattr(runtime.RuntimeDbt, "_collect_inputs", MagicMock())
    monkeypatch.setattr(runtime.RuntimeDbt, "_configure_execution", configure)
    monkeypatch.setattr(runtime, "transform", MagicMock(side_effect=ValueError("dbt down")))
    runtime.cleanup.side_effect = lambda tables, project, path: shutil.rmtree(path)

    with pytest.raises(RuntimeError, match="dbt down"):
        runtime.RuntimeDbt("my-project").run(_run(outputs={"output_table": "out"}))

    runtime.cleanup.assert_called_once_with([], "my-project", configure.call_args.args[0])


def test_run_works_in_a_new_directory_outside_the_working_directory(runtime, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    roots = []
    monkeypatch.setattr(runtime.RuntimeDbt, "_collect_inputs", MagicMock())
    monkeypatch.setattr(
        runtime.RuntimeDbt, "_configure_execution", MagicMock(side_effect=lambda root, *args: roots.append(root))
    )
    monkeypatch.setattr(runtime, "transform", MagicMock(side_effect=lambda output, root: roots.append(root)))
    for name in ("validate_results", "create_dataitem", "build_status"):
        monkeypatch.setattr(runtime, name, MagicMock())
    runtime.cleanup.side_effect = lambda tables, project, path: shutil.rmtree(path)

    runtime.RuntimeDbt("my-project").run(_run(outputs={"output_table": "out"}))

    run_dir = roots[0]
    assert roots == [run_dir, run_dir]
    assert not run_dir.is_relative_to(tmp_path)
    runtime.cleanup.assert_called_once_with([], "my-project", run_dir)
