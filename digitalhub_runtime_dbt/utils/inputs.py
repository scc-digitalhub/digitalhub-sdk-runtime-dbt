# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from digitalhub.entities.dataitem.table.entity import DataitemTable
from digitalhub.stores.data.api import get_store
from digitalhub.utils.exceptions import EntityError
from digitalhub.utils.logger.logger import get_logger

from digitalhub_runtime_dbt.utils.configuration import get_creds

logger = get_logger(__file__)


def materialize_dataitem(dataitem: DataitemTable, name: str, project: str) -> str:
    """
    Write dataitem in a postgres table of the project schema, without saving it in Core, and return the table name.
    """
    try:
        logger.info(f"Collecting dataitem '{dataitem.name}' as dataframe.")
        df = dataitem.as_df()

        table_name = f"{name}_v{dataitem.id}"
        path = f"sql://{get_creds()[4]}/{project}/{table_name}"
        logger.info(f"Writing dataframe to table '{table_name}'.")
        get_store(path, project).write_df(df, path, if_exists="replace")
        return table_name
    except Exception as e:
        msg = f"Something got wrong during dataitem {name} materialization. Exception: {e.__class__}. Error: {e.args}"
        logger.exception(msg)
        raise EntityError(msg) from e
