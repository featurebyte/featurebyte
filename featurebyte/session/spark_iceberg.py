"""
SparkIcebergSession class

Spark session whose warehouse tables are Apache Iceberg tables registered in an Iceberg
catalog (for example an Iceberg REST catalog).
"""

from __future__ import annotations

import os
from typing import Any, Dict, Optional

from featurebyte.common.path_util import get_package_root
from featurebyte.enum import InternalName, SourceType
from featurebyte.logging import get_logger
from featurebyte.query_graph.sql.udf_registry import SPARK_UDF_CLASS_MAPPING
from featurebyte.session.base import BaseSchemaInitializer
from featurebyte.session.base_spark import (
    BaseSparkMetadataSchemaInitializer,
    BaseSparkSchemaInitializer,
)
from featurebyte.session.spark import SparkSession

logger = get_logger(__name__)


class SparkIcebergMetadataSchemaInitializer(BaseSparkMetadataSchemaInitializer):
    """
    Metadata schema initializer for Spark with Iceberg tables
    """

    async def create_metadata_table_if_not_exists(self, current_migration_version: int) -> None:
        if await self.metadata_table_exists():
            return
        for query in [
            (
                f"""
                CREATE TABLE IF NOT EXISTS METADATA_SCHEMA (
                    WORKING_SCHEMA_VERSION INT,
                    {InternalName.MIGRATION_VERSION} INT,
                    FEATURE_STORE_ID STRING,
                    CREATED_AT TIMESTAMP
                )  USING ICEBERG
                """
            ),
            (
                f"""
                INSERT INTO METADATA_SCHEMA
                SELECT
                    0 AS WORKING_SCHEMA_VERSION,
                    {current_migration_version} AS {InternalName.MIGRATION_VERSION},
                    NULL AS FEATURE_STORE_ID,
                    CURRENT_TIMESTAMP() AS CREATED_AT
                """
            ),
        ]:
            await self.session.execute_query(query)


class SparkIcebergSchemaInitializer(BaseSparkSchemaInitializer):
    """
    Schema initializer for Spark with Iceberg tables

    Iceberg catalogs cannot store functions, so the UDFs from the jar are registered as temporary
    functions for each connection (see SparkIcebergSession) instead of persistent functions.
    """

    def __init__(self, session: SparkIcebergSession):
        super().__init__(session=session)
        self.metadata_schema_initializer = SparkIcebergMetadataSchemaInitializer(session)

    async def drop_all_objects_in_working_schema(self) -> None:
        if not await self.schema_exists():
            return
        # functions are temporary and are not stored in the working schema
        for name in await self.list_droppable_tables_in_working_schema():
            await self.drop_object("TABLE", name)

    async def register_functions_from_jar(self) -> None:
        session = self.session
        assert isinstance(session, SparkIcebergSession)
        session.register_temporary_udfs(raise_on_error=True)


class SparkIcebergSession(SparkSession):
    """
    Spark session for warehouses with Iceberg tables
    """

    source_type: SourceType = SourceType.SPARK_ICEBERG

    def initializer(self) -> BaseSchemaInitializer:
        return SparkIcebergSchemaInitializer(self)

    @staticmethod
    def _udf_jar_file_name() -> str:
        sql_directory = os.path.join(get_package_root(), "sql", "spark")
        for filename in os.listdir(sql_directory):
            if filename.endswith(".jar"):
                return filename
        raise FileNotFoundError("Spark hive udf jar not found")

    def register_temporary_udfs(self, raise_on_error: bool = False) -> None:
        """
        Register the UDFs in the jar as temporary functions on the current connection

        Temporary functions only live as long as the Spark session of the connection. That is the
        reason this needs to be done every time a connection is established. The jar is expected to
        be at the storage path (it is uploaded when the working schema is initialized).

        Parameters
        ----------
        raise_on_error: bool
            Whether to raise on error. If False, the error is logged and registration stops, since
            the jar might not have been uploaded yet when the first connection is created.

        Raises
        ------
        Exception
            If registering a function fails and raise_on_error is True
        """
        if self._connection is None:
            return
        jar_file_name = self._udf_jar_file_name()
        if not raise_on_error:
            # Registering before the jar exists fails and appears to leave the Spark session unable
            # to load the jar afterwards, so only register on connect when the jar is there already
            try:
                with self._storage.open(jar_file_name, "rb"):
                    pass
            except Exception:  # pylint: disable=broad-exception-caught
                logger.debug("UDF jar not uploaded yet, skip registering temporary UDFs")
                return
        jar_path = f"{self.storage_path.rstrip('/')}/{jar_file_name}"
        cursor = self._connection.cursor()
        try:
            for function_name, class_name in SPARK_UDF_CLASS_MAPPING.items():
                cursor.execute(
                    f"CREATE OR REPLACE TEMPORARY FUNCTION {function_name} AS '{class_name}' "
                    f"USING JAR '{jar_path}'"
                )
        except Exception as exc:  # pylint: disable=broad-exception-caught
            if raise_on_error:
                raise
            logger.debug(
                "Failed to register temporary UDFs on connection", extra={"error": str(exc)}
            )
        finally:
            cursor.close()

    def _get_connection_configuration(self) -> Optional[Dict[str, str]]:
        # FeatureByte writes and reads the same tables from different sessions, so the Iceberg
        # catalog must not serve table metadata cached by the session
        return {f"spark.sql.catalog.{self.catalog_name}.cache-enabled": "false"}

    def __init__(self, **data: Any) -> None:
        super().__init__(**data)
        # storage is only available after the base class has opened the first connection, so the
        # temporary UDFs of a newly created session are registered here
        self.register_temporary_udfs(raise_on_error=False)

    def _initialize_connection(self) -> None:
        super()._initialize_connection()
        try:
            _ = self._storage
        except AttributeError:
            # first connection of a new session, handled in __init__
            return
        self.register_temporary_udfs(raise_on_error=False)

    async def _register_table_from_uploaded_file(self, table_name: str, remote_path: str) -> None:
        try:
            await self.execute_query(
                f"CREATE OR REPLACE TABLE `{table_name}` USING ICEBERG "
                f"AS SELECT * FROM PARQUET.`{self.storage_path}/{remote_path}`"
            )
        finally:
            # clean up staging file
            try:
                self.delete_path_from_storage(remote_path=remote_path)
            except Exception as exc:  # pylint: disable=broad-exception-caught
                logger.error(f"Exception while deleting temp file {remote_path}: {exc}")
