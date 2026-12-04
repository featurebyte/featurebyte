"""
Spark Iceberg offline store (Spark thrift server with Iceberg tables)
"""

from typing import Literal

from featurebyte.feast.infra.offline_stores.spark_thrift import (
    SparkThriftOfflineStore,
    SparkThriftOfflineStoreConfig,
)
from featurebyte.session.base_spark import BaseSparkSession
from featurebyte.session.spark_iceberg import SparkIcebergSession


class SparkIcebergOfflineStoreConfig(SparkThriftOfflineStoreConfig):
    """Offline store config for Spark with Iceberg tables"""

    type: Literal["spark_iceberg.offline"] = "spark_iceberg.offline"  # type: ignore[assignment]
    """ Offline store type selector"""

    def get_db_session(self) -> BaseSparkSession:
        return SparkIcebergSession(**self.model_dump())


class SparkIcebergOfflineStore(SparkThriftOfflineStore):
    """Offline store for Spark with Iceberg tables"""
