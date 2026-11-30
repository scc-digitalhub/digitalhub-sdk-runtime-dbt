# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from digitalhub.plugins import EntityIORunMixin, LocalExecutionRunMixin, Run

from digitalhub_runtime_dbt.entities.run.transform.spec import RunSpecDbtRun
from digitalhub_runtime_dbt.entities.run.transform.status import RunStatusDbtRun


class RunDbtRun(LocalExecutionRunMixin, EntityIORunMixin, Run[RunSpecDbtRun, RunStatusDbtRun]):
    """
    RunDbtRun class.
    """
