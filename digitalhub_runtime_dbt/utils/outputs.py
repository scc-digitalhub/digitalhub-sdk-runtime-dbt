# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import typing

from digitalhub.factory.entity import entity_factory
from digitalhub.plugins import EntityKey, EntityKinds, Relationship, State
from digitalhub.utils.data_utils import build_preview, check_preview_size
from digitalhub.utils.logger.logger import get_logger
from psycopg2 import sql

from digitalhub_runtime_dbt.utils.configuration import get_connection

if typing.TYPE_CHECKING:
    from dbt.cli.main import dbtRunnerResult
    from dbt.contracts.results import RunResult
    from digitalhub.entities.dataitem.table.entity import DataitemTable

logger = get_logger(__file__)

# Postgres type mapper to frictionless types.
TYPE_MAPPER = {
    16: "boolean",  # bool
    18: "string",  # char
    20: "integer",  # int8
    21: "integer",  # int2
    23: "integer",  # int4
    25: "string",  # text
    114: "object",  # json
    142: "string",  # xml
    650: "string",  # cidr
    700: "number",  # float4
    701: "number",  # float8
    774: "string",  # macaddr8
    829: "string",  # macaddr
    869: "string",  # inet
    1043: "string",  # varchar
    1082: "date",  # date
    1083: "time",  # time
    1114: "datetime",  # timestamp
    1184: "datetime",  # timestamptz
    1266: "time",  # timetz
    1700: "number",  # numeric
    2950: "string",  # uuid
}


def validate_results(run_result: dbtRunnerResult, output: str, project: str) -> RunResult:
    """
    Return the last dbt result, checking that it succeeded and is the output model of the project.

    Raise RuntimeError otherwise.
    """
    if run_result.result is None:
        raise RuntimeError(f"dbt failed: {run_result.exception}")
    if not run_result.result:
        raise RuntimeError("No results found.")

    result = run_result.result[-1]
    if result.status.value != "success":
        raise RuntimeError(f"Function execution failed: {result.status.value}.")
    if result.node.package_name != project.replace("-", "_"):
        raise RuntimeError(f"Wrong project name. Got {result.node.package_name}, expected {project.replace('-', '_')}.")
    if result.node.name != output:
        raise RuntimeError(f"Wrong output name. Got {result.node.name}, expected {output}.")
    return result


def create_dataitem(result: RunResult, project: str, uuid: str, run_key: str) -> DataitemTable:
    """
    Create and save the output dataitem of the run, with schema and preview, or raise RuntimeError.
    """
    try:
        columns, data, rows_count = get_data_sample(result.node.name, uuid, project)
        relation = result.node.relation_name.replace('"', "").split(".")
        dataitem = typing.cast(
            "DataitemTable",
            entity_factory.build_entity_from_params(
                project=project,
                name=result.node.name,
                kind=EntityKinds.DATAITEM_TABLE.value,
                path=f"sql://{'/'.join(relation)}",
                uuid=uuid,
                schema={"fields": [{"name": c.name, "type": TYPE_MAPPER.get(c.type_code, "any")} for c in columns]},
            ),
        )
        dest = f"{run_key}:{EntityKey.parse(run_key).id}"
        dataitem.add_relationship(relation=Relationship.PRODUCEDBY.value, dest=dest)
        dataitem.status.preview = check_preview_size(build_preview([c.name for c in columns], data, rows_count))
        dataitem.save()
        return dataitem
    except Exception as e:
        msg = f"Something got wrong during dataitem creation. Exception: {e.__class__}. Error: {e.args}"
        logger.exception(msg)
        raise RuntimeError(msg) from e


def get_data_sample(table_name: str, uuid: str, project: str) -> tuple[tuple, list[tuple], int]:
    """
    Get columns, the first 10 rows and the row count of the dbt output table in the project schema.
    """
    connection = get_connection()
    logger.info("Getting columns and data sample from dbt results.")
    table = sql.Identifier(project, f"{table_name}_v{uuid}")
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(sql.SQL("SELECT * FROM {table} LIMIT 10;").format(table=table))
            columns = cursor.description
            data = cursor.fetchall()
            cursor.execute(sql.SQL("SELECT count(*) FROM {table};").format(table=table))
            rows_count = cursor.fetchone()[0]
        return columns, data, rows_count
    finally:
        logger.info("Closing connection to postgres.")
        connection.close()


def build_status(dataitem: DataitemTable, result: RunResult, output_table: str) -> dict:
    """
    Build the status of the completed run, with the output dataitem and the dbt result.
    """
    return {
        "state": State.COMPLETED.value,
        "outputs": {output_table: dataitem.key},
        "results": {"dbt_result": result.to_dict()},
    }
