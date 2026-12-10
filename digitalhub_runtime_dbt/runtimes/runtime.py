# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import typing
from collections.abc import Callable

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
    get_output_table_name,
    save_function_source,
)
from digitalhub_runtime_dbt.utils.functions import transform
from digitalhub_runtime_dbt.utils.inputs import materialize_dataitem
from digitalhub_runtime_dbt.utils.outputs import build_status, create_dataitem_, parse_results

if typing.TYPE_CHECKING:
    from dbt.contracts.results import RunResult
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

        # UUID for output dataitem and dbt execution
        self.uuid = build_uuid()

        # Registries
        self._input_dataitems: list[dict[str, str]] = []
        self._versioned_tables: list[str] = []

    def run(self, run: Run[RunSpecDbtRun]) -> dict:
        """
        Run function.
        """
        logger.info("Validating task.")
        action = self._validate_task(run)
        executable = self._get_executable(action)

        logger.info("Starting task.")
        spec = run.spec
        project = run.project
        run_key = run.key

        logger.info("Collecting inputs.")
        self._collect_inputs(spec, project)

        logger.info("Configure execution.")
        output_table = self._configure_execution(spec, project)

        logger.info("Executing run.")
        results = self._execute(executable, output_table, self.runtime_dir)

        logger.info("Collecting outputs.")
        output = self._collect_outputs(results, output_table, project, run_key)
        status = build_status(output, results, output_table)

        logger.info("Clean up environment.")
        self._cleanup(project)

        logger.info("Task completed, returning run status.")
        return status

    @staticmethod
    def _get_executable(action: str) -> Callable:
        """
        Select function according to action.
        """
        if action == Actions.TRANSFORM.value:
            return transform
        raise NotImplementedError

    ##############################
    # Inputs
    ##############################

    def _collect_inputs(self, spec: RunSpecDbtRun, project: str) -> None:
        """
        Parse inputs from run spec and materialize dataitems in postgres.
        """
        # Collect input dataitems
        for param, di in (spec.inputs or {}).items():
            di = entity_factory.build_entity_from_dict(di)
            if not isinstance(di, DataitemTable):
                raise EntityError(f"Expected DataitemTable, got {type(di).__name__}.")

            # Register dataitem in a dict to be used for inputs confs generation
            self._input_dataitems.append({"name": param, "id": di.id})

            # Materialize dataitem in postgres
            table = materialize_dataitem(di, param, project)

            # Save versioned table name to be used for cleanup
            self._versioned_tables.append(table)

    ##############################
    # Configuration
    ##############################

    def _configure_execution(
        self,
        spec: RunSpecDbtRun,
        project: str,
    ) -> str:
        """
        Initialize a dbt project with a model and a schema definition.
        """
        model_dir = self.runtime_dir / "models"
        model_dir.mkdir(parents=True, exist_ok=True)

        output_table = get_output_table_name(spec.outputs or {})
        query = save_function_source(self.tmp_dir, spec.source or {})

        # Generate profile yaml file
        generate_dbt_profile_yml(self.runtime_dir, project)

        # Generate project yaml file
        generate_dbt_project_yml(self.runtime_dir, model_dir, project.replace("-", "_"))

        # Generate outputs confs
        generate_outputs_conf(model_dir, query, output_table, self.uuid)

        # Generate inputs confs for every dataitem
        for di in self._input_dataitems:
            generate_inputs_conf(model_dir, di["name"], di["id"], project)

        return output_table

    ##############################
    # Outputs
    ##############################

    def _collect_outputs(
        self,
        results: RunResult,
        output_table: str,
        project: str,
        run_key: str,
    ) -> DataitemTable:
        """
        Collect outputs.
        """
        parsed_result = parse_results(results, output_table, project)
        return create_dataitem_(parsed_result, project, self.uuid, run_key)

    ##############################
    # Cleanup
    ##############################

    def _cleanup(self, project: str) -> None:
        """
        Cleanup environment.
        """
        cleanup(self._versioned_tables, project, self.tmp_dir)
