"""
Tests for feature store model
"""

import pytest

from featurebyte.enum import SourceType
from featurebyte.models.feature_store import FeatureStoreModel
from featurebyte.query_graph.node.schema import SparkDetails, SparkIcebergDetails

SPARK_DETAILS = {
    "host": "localhost",
    "port": 10000,
    "storage_type": "s3",
    "storage_url": "http://localhost:9000/bucket/prefix",
    "storage_path": "s3a://bucket/prefix",
    "catalog_name": "catalog",
    "schema_name": "schema",
}


@pytest.mark.parametrize(
    "source_type,details,expected_class",
    [
        (SourceType.SPARK, SPARK_DETAILS, SparkDetails),
        (SourceType.SPARK_ICEBERG, SPARK_DETAILS, SparkIcebergDetails),
        (SourceType.SPARK_ICEBERG, SparkDetails(**SPARK_DETAILS), SparkIcebergDetails),
    ],
)
def test_details_class_follows_source_type(source_type, details, expected_class):
    """
    Test the details class is chosen using the source type when details are identical
    """
    feature_store = FeatureStoreModel(name="store", type=source_type, details=details)
    assert type(feature_store.details) is expected_class
    assert feature_store.get_source_info().source_type == source_type

    # same result when loaded back from a dictionary (e.g. from persistent)
    loaded = FeatureStoreModel(**feature_store.model_dump(by_alias=True))
    assert type(loaded.details) is expected_class
    assert loaded.get_source_info().source_type == source_type
