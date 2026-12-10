# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import typing

from digitalhub.entities.dataitem.table.entity import DataitemTable
from digitalhub.factory.entity import entity_factory
from digitalhub.plugins import Runtime, build_uuid
from digitalhub.utils.exceptions import EntityError
from digitalhub.utils.logger.logger import get_logger

from digitalhub_runtime_dbt.entities._commons.enums import Actions
from digitalhub_runtime_dbt.entities.run.transform.spec import RunSpecDbtRun
from digitalhub_runtime_dbt.utils.configuration import (
    cleanup,
    generate_dbt_profile_yml,
    generate_dbt_project_yml,
    generate_inputs_conf,
    generate_outputs_conf,
    save_function_source,
)
from digitalhub_runtime_dbt.utils.functions import transform
from digitalhub_runtime_dbt.utils.inputs import materialize_dataitem
from digitalhub_runtime_dbt.utils.outputs import build_status, create_dataitem, validate_results

if typing.TYPE_CHECKING:
    from digitalhub.plugins import Run

logger = get_logger(__file__)


class RuntimeDbt(Runtime[RunSpecDbtRun]):
    """
    Runtime Dbt class.
    """

    def __init__(self, project: str) -> None:
        super().__init__(project)
        self.runtime_dir = self._working_dir("runtime_dbt")
        self.tmp_dir = self._working_dir("tmp")
        self.uuid = build_uuid()
        self._input_dataitems: list[dict[str, str]] = []
        self._versioned_tables: list[str] = []

    def run(self, run: Run[RunSpecDbtRun]) -> dict:
        """
        Run function.
        """
        logger.info("Validating task.")
        if self._validate_task(run) != Actions.TRANSFORM.value:
            raise NotImplementedError

        logger.info("Starting task.")
        spec = run.spec
        project = run.project
        output_table = (spec.outputs or {}).get("output_table")
        if output_table is None:
            raise RuntimeError("Must pass reference to 'output_table'.")

        try:
            logger.info("Collecting inputs.")
            self._collect_inputs(spec, project)

            logger.info("Configure execution.")
            self._configure_execution(spec, project, output_table)

            logger.info("Executing run.")
            results = self._execute(transform, output_table, self.runtime_dir)

            logger.info("Collecting outputs.")
            result = validate_results(results, output_table, project)
            output = create_dataitem(result, project, self.uuid, run.key)
            status = build_status(output, result, output_table)
        finally:
            logger.info("Clean up environment.")
            cleanup(self._versioned_tables, project, self.tmp_dir)

        logger.info("Task completed, returning run status.")
        return status

    def _collect_inputs(self, spec: RunSpecDbtRun, project: str) -> None:
        """
        Parse inputs from run spec and materialize dataitems in postgres.
        """
        for param, di in (spec.inputs or {}).items():
            di = entity_factory.build_entity_from_dict(di)
            if not isinstance(di, DataitemTable):
                raise EntityError(f"Expected DataitemTable, got {type(di).__name__}.")
            self._input_dataitems.append({"name": param, "id": di.id})
            self._versioned_tables.append(materialize_dataitem(di, param, project))

    def _configure_execution(self, spec: RunSpecDbtRun, project: str, output_table: str) -> None:
        """
        Initialize a dbt project with a model and a schema definition.
        """
        model_dir = self.runtime_dir / "models"
        model_dir.mkdir(parents=True, exist_ok=True)

        query = save_function_source(self.tmp_dir, spec.source or {})

        generate_dbt_profile_yml(self.runtime_dir, project)
        generate_dbt_project_yml(self.runtime_dir, model_dir, project.replace("-", "_"))
        generate_outputs_conf(model_dir, query, output_table, self.uuid)
        for di in self._input_dataitems:
            generate_inputs_conf(model_dir, di["name"], di["id"], project)
