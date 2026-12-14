import sys
import types
from pathlib import Path

import pytest


class FailingDbtRunner:
    def invoke(self, args):
        if args != "clean":
            raise RuntimeError("dbt down")


def test_transform_goes_back_to_the_working_directory_when_dbt_fails(load, monkeypatch, tmp_path):
    for name in ("dbt", "dbt.cli"):
        package = types.ModuleType(name)
        package.__path__ = []
        monkeypatch.setitem(sys.modules, name, package)
    main = types.ModuleType("dbt.cli.main")
    main.dbtRunner = FailingDbtRunner
    monkeypatch.setitem(sys.modules, "dbt.cli.main", main)
    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.chdir(tmp_path)

    with pytest.raises(RuntimeError, match="dbt down"):
        load("digitalhub_runtime_dbt.utils.functions").transform("out", project)

    assert Path.cwd() == tmp_path
