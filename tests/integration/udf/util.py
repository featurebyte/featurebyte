"""
Helper functions for udf testing
"""

from sqlglot import expressions

from featurebyte.enum import SourceType
from featurebyte.query_graph.sql.common import get_fully_qualified_function_call, sql_to_string

OVERFLOW_INT = 123123123123123


async def execute_query_with_udf(session, function_name, args):
    if session.source_type == SourceType.SPARK_ICEBERG:
        # functions are temporary (not stored in a schema), so they are called without a qualifier
        udf_expr = expressions.Anonymous(this=function_name, expressions=args)
    else:
        udf_expr = get_fully_qualified_function_call(
            session.database_name,
            session.schema_name,
            function_name,
            args,
        )
    query = sql_to_string(
        expressions.select(expressions.alias_(udf_expr, alias="OUT", quoted=False)),
        session.source_type,
    )
    df = await session.execute_query(query)
    output = df.iloc[0]["OUT"]
    return output
