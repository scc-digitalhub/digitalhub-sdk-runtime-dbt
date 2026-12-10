# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from digitalhub.entities.dataitem.table.entity import DataitemTable
from digitalhub.plugins import EntityKinds, new_dataitem
from digitalhub.utils.exceptions import EntityError
from digitalhub.utils.logger.logger import get_logger

from digitalhub_runtime_dbt.utils.configuration import CredsConfigurator

logger = get_logger(__file__)


def materialize_dataitem(dataitem: DataitemTable, name: str, project: str) -> str:
    """
    Materialize dataitem in postgres, in the schema of the project of the run.
    """
    try:
        logger.info(f"Collecting dataitem '{dataitem.name}' as dataframe.")
        df = dataitem.as_df()

        database = CredsConfigurator().get_database()

        # Table must have underscores to be compatible with DBT
        table_name = f"{name}_v{dataitem.id}"
        materialized_path = f"sql://{database}/{project}/{table_name}"

        # Backend name must not have underscores
        dataitem_table_name = table_name.replace("_", "-")
        logger.info(f"Creating new dataitem '{dataitem_table_name}'.")
        materialized_dataitem = new_dataitem(
            project=dataitem.project,
            name=dataitem_table_name,
            kind=EntityKinds.DATAITEM_TABLE.value,
            path=materialized_path,
        )
        if not isinstance(materialized_dataitem, DataitemTable):
            raise EntityError(f"Expected DataitemTable, got {type(materialized_dataitem).__name__}.")
        logger.info(f"Writing dataframe to dataitem '{dataitem_table_name}'.")
        materialized_dataitem.write_df(df=df, if_exists="replace")

        # Return the table name to drop then
        return table_name
    except Exception as e:
        msg = f"Something got wrong during dataitem {name} materialization. Exception: {e.__class__}. Error: {e.args}"
        logger.exception(msg)
        raise EntityError(msg) from e
