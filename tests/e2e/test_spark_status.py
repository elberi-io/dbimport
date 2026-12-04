"""The executor count of yarn_statistics, read from the Spark of the runner.

Runs in the runner container only (pyspark is in the uv group e2e).
"""

from typing import TYPE_CHECKING

from dbimport.operations import spark_status

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def test_count_executors_local_mode_without_executors_returns_zero(
    spark: "SparkSession",
) -> None:
    spark.range(10).count()

    assert spark_status.count_executors(spark.sparkContext) == 0
