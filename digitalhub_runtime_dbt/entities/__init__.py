# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from digitalhub.plugins import (
    Action,
    ExecFamily,
    FunctionDef,
    RunDef,
    SourceBuilderMixin,
    TaskDef,
    TaskSpecFunction,
)

from digitalhub_runtime_dbt.entities._commons.enums import Actions, EntityKinds
from digitalhub_runtime_dbt.entities.function.dbt.entity import FunctionDbt
from digitalhub_runtime_dbt.entities.function.dbt.spec import FunctionSpecDbt
from digitalhub_runtime_dbt.entities.run.transform.entity import RunDbtRun
from digitalhub_runtime_dbt.entities.run.transform.spec import RunSpecDbtRun
from digitalhub_runtime_dbt.entities.run.transform.status import RunStatusDbtRun

dbt = ExecFamily(
    executable=FunctionDef(EntityKinds.FUNCTION_DBT, FunctionSpecDbt, entity=FunctionDbt, mixins=(SourceBuilderMixin,)),
    actions={
        Actions.TRANSFORM: Action(
            task=TaskDef(EntityKinds.TASK_DBT_TRANSFORM, TaskSpecFunction),
            run=RunDef(EntityKinds.RUN_DBT_TRANSFORM, RunSpecDbtRun, entity=RunDbtRun, status=RunStatusDbtRun),
        ),
    },
    # Imported on first use: the entities register even when the runtime cannot be
    # imported, and the import error is reported when a run executes locally.
    runtime_builder="digitalhub_runtime_dbt.runtimes.builder:RuntimeDbtBuilder",
)

entity_plugins = dbt.plugins()
