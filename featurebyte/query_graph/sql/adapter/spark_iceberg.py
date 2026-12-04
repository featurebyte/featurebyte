"""
SparkIcebergAdapter class for generating Spark SQL expressions for warehouses that store tables
in the Apache Iceberg format (for example Spark with an Iceberg REST catalog)
"""

from __future__ import annotations

from sqlglot import expressions
from sqlglot.expressions import Expression, Select
from typing_extensions import Literal

from featurebyte.enum import SourceType
from featurebyte.query_graph.node.schema import TableDetails
from featurebyte.query_graph.sql.adapter.spark import SparkAdapter
from featurebyte.query_graph.sql.common import get_fully_qualified_table_name, quoted_identifier


class SparkIcebergAdapter(SparkAdapter):
    """
    Helper class to generate SQL expressions for Spark with Iceberg tables

    The query syntax is the same as Spark. The difference is in table creation, where Delta
    specific format and properties are replaced with Iceberg ones.
    """

    source_type = SourceType.SPARK_ICEBERG

    @classmethod
    def create_table_as(
        cls,
        table_details: TableDetails,
        select_expr: Select | str,
        kind: Literal["TABLE", "VIEW"] = "TABLE",
        partition_keys: list[str] | None = None,
        replace: bool = False,
        exists: bool = False,
    ) -> Expression:
        """
        Construct query to create a table using a select statement

        Parameters
        ----------
        table_details: TableDetails
            TableDetails of the table to be created
        select_expr: Select | str
            Select expression
        kind: Literal["TABLE", "VIEW"]
            Kind of table to create
        partition_keys: list[str] | None
            Partition keys
        replace: bool
            Whether to replace the table if exists
        exists: bool
            Whether to create the table only if it doesn't exist

        Returns
        -------
        Expression
        """
        destination_expr = get_fully_qualified_table_name(table_details.model_dump())

        properties = None
        if kind == "TABLE":
            table_properties: list[expressions.Property] = [
                expressions.FileFormatProperty(this=expressions.Var(this="ICEBERG")),
            ]
            if partition_keys:
                table_properties.append(
                    expressions.PartitionedByProperty(
                        this=expressions.Schema(
                            expressions=[quoted_identifier(key) for key in partition_keys]
                        )
                    )
                )
            properties = expressions.Properties(expressions=table_properties)

        return expressions.Create(
            this=expressions.Table(this=destination_expr),
            kind=kind,
            expression=select_expr,
            properties=properties,
            replace=replace,
            exists=exists,
        )
