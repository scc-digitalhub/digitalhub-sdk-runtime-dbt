# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import shutil
from pathlib import Path

import psycopg2
from digitalhub.plugins import fetch_source
from digitalhub.stores.client.common.api import get_credentials_and_config
from digitalhub.stores.client.common.enums import ConfigurationVars, CredentialsVars
from digitalhub.utils.generic_utils import decode_base64_string
from digitalhub.utils.logger.logger import get_logger
from psycopg2 import sql

logger = get_logger(__file__)

##############################
# Templates
##############################

PROJECT_TEMPLATE = """
name: "{}"
version: "1.0.0"
config-version: 2
profile: "postgres"
model-paths: ["{}"]
models:
""".lstrip("\n")

MODEL_TEMPLATE_VERSION = """
models:
  - name: {}
    latest_version: {}
    versions:
        - v: {}
          config:
            materialized: table
""".lstrip("\n")

PROFILE_TEMPLATE = """
postgres:
    outputs:
        dev:
            type: postgres
            host: "{}"
            user: "{}"
            pass: "{}"
            port: {}
            dbname: "{}"
            schema: "{}"
    target: dev
""".lstrip("\n")


def generate_dbt_profile_yml(root: Path, project: str) -> None:
    """
    Write the dbt profiles.yml in root, with the PostgreSQL connection of the configurator and the project schema.
    """
    profiles_path = root / "profiles.yml"
    host, port, user, password, db = CredsConfigurator().get_creds()
    profiles_path.write_text(PROFILE_TEMPLATE.format(host, user, password, int(port), db, project))


def generate_dbt_project_yml(root: Path, model_dir: Path, project: str) -> None:
    """
    Write the dbt_project.yml of the project in root, with the name of model_dir as model path.
    """
    project_path = root / "dbt_project.yml"
    project_path.write_text(PROJECT_TEMPLATE.format(project, model_dir.name))


def generate_outputs_conf(model_dir: Path, sql: str, output: str, uuid: str) -> None:
    """
    Write the SQL model of the output and the YAML that versions its table with uuid.
    """
    sql_path = model_dir / f"{output}.sql"
    sql_path.write_text(sql)

    output_path = model_dir / f"{output}.yml"
    output_path.write_text(MODEL_TEMPLATE_VERSION.format(output, uuid, uuid))


def generate_inputs_conf(model_dir: Path, name: str, uuid: str, project: str) -> None:
    """
    Write the YAML that versions an input table with uuid and the SQL that selects it from the project schema.
    """
    # write schema and version detail for inputs versioning
    input_path = model_dir / f"{name}.yml"
    input_path.write_text(MODEL_TEMPLATE_VERSION.format(name, uuid, uuid))

    # write also sql select for the schema
    sql_path = model_dir / f"{name}_v{uuid}.sql"
    sql_path.write_text(f'SELECT * FROM "{project}"."{name}_v{uuid}"')


##############################
# Utils
##############################


def get_output_table_name(outputs: dict) -> str:
    """
    Return the ``output_table`` of the run outputs, or raise RuntimeError if it is missing.
    """
    try:
        return outputs["output_table"]
    except KeyError as e:
        msg = f"Must pass reference to 'output_table'. Exception: {e.__class__}. Error: {e.args}"
        logger.exception(msg)
        raise RuntimeError(msg) from e


##############################
# Source
##############################


def save_function_source(path: Path, source_spec: dict) -> str:
    """
    Save the function source into path and return its SQL code.

    The source is inline ``code``, ``base64``, or a git, http(s) or S3 ``source`` whose
    ``handler`` file is read. Raise RuntimeError if there is no source or its scheme is not supported.
    """
    # Get relevant information
    code = source_spec.get("code")
    base64 = source_spec.get("base64")
    source = source_spec.get("source")
    handler: str = source_spec.get("handler")

    if code is not None:
        return code

    if base64 is not None:
        return decode_base64_string(base64)

    if source is None:
        raise RuntimeError("Function source not found in spec.")

    fetch_source(path, source)

    if handler is not None:
        return (path / handler).read_text()

    raise RuntimeError("Unable to collect source.")


##############################
# Creds configurator
##############################


class CredsConfigurator:
    """
    Database credentials configurator for dbt operations.
    """

    def get_creds(self) -> tuple:
        """
        Retrieve and validate database credentials.
        """
        creds_dict = get_credentials_and_config()
        return (
            creds_dict[ConfigurationVars.DB_HOST.value],
            creds_dict[ConfigurationVars.DB_PORT.value],
            creds_dict[CredentialsVars.DB_USERNAME.value],
            creds_dict[CredentialsVars.DB_PASSWORD.value],
            creds_dict[ConfigurationVars.DB_DATABASE.value],
        )

    def get_database(self) -> str:
        """
        Return the database name of the credentials.
        """
        return self.get_creds()[4]


##############################
# Engine
##############################


def get_connection() -> psycopg2.extensions.connection:
    """
    Return a PostgreSQL connection with autocommit, using the configurator's credentials.
    """
    host, port, user, password, db = CredsConfigurator().get_creds()
    try:
        return psycopg2.connect(host=host, port=port, database=db, user=user, password=password)
    except Exception as e:
        msg = f"Unable to connect to postgres with validated credentials. Exception: {e.__class__}. Error: {e.args}"
        logger.exception(msg)
        raise RuntimeError(msg) from e


##############################
# Cleanup
##############################


def cleanup(tables: list[str], project: str, tmp_dir: Path) -> None:
    """
    Drop the given tables of the project schema and remove the temporary directory.

    A database error raises RuntimeError; the directory is removed anyway.
    """
    connection = None
    try:
        connection = get_connection()
        with connection, connection.cursor() as cursor:
            for table in tables:
                logger.info(f"Dropping table '{table}'.")
                query = sql.SQL("DROP TABLE {table}").format(table=sql.Identifier(project, table))
                cursor.execute(query)
    except Exception as e:
        msg = f"Something got wrong during environment cleanup. Exception: {e.__class__}. Error: {e.args}"
        logger.exception(msg)
        raise RuntimeError(msg) from e
    finally:
        if connection is not None:
            logger.info("Closing connection to postgres.")
            connection.close()
        logger.info("Removing temporary directory.")
        shutil.rmtree(tmp_dir, ignore_errors=True)
