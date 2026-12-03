"""The local end-to-end environment works (compose.e2e.yaml, DEVELOPMENT.md).

Runs in the runner container only:
docker compose -f compose.e2e.yaml run --rm --build runner
"""

import os
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import pytest
import sqlalchemy as sa

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

KEYTAB = "/keytabs/dbimport.keytab"
PRINCIPAL = "dbimport@DBIMPORT.TEST"
JARS = Path("/opt/e2e/jars")
WAREHOUSE = Path("/warehouse")
METASTORE_DB = "mysql+pymysql://hive:hive@mysql:3306/metastore"
SOURCE_JDBC = "jdbc:mysql://mysql:3306/source"


@pytest.fixture(scope="module")
def spark() -> Iterator["SparkSession"]:
    from pyspark.sql import SparkSession

    # The settings of import_operations.Operation.start_spark for hive_direct;
    # the metastore URI comes from spark-defaults.conf, as on a cluster. Hadoop
    # security is off here, so Spark ignores the Kerberos settings: only the
    # kinit test covers Kerberos.
    session = (
        SparkSession.builder.master("local[2]")
        .appName("DBImport e2e environment check")
        .config("spark.jars", ",".join(str(j) for j in sorted(JARS.glob("*.jar"))))
        .config("spark.kerberos.keytab", KEYTAB)
        .config("spark.kerberos.principal", PRINCIPAL)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.hive", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hive.type", "hive")
        .config("spark.sql.catalog.hive.cache-enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def iceberg_table(spark: "SparkSession") -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS hive.e2e_check")
    spark.sql(
        "CREATE OR REPLACE TABLE hive.e2e_check.numbers (id INT, name STRING)"
        " USING iceberg"
    )
    spark.sql("INSERT INTO hive.e2e_check.numbers VALUES (1, 'one'), (2, 'two')")
    return "hive.e2e_check.numbers"


def test_kinit_with_the_runner_keytab_gives_a_ticket(tmp_path: Path) -> None:
    env = os.environ | {"KRB5CCNAME": f"FILE:{tmp_path / 'ccache'}"}

    subprocess.run(["kinit", "-kt", KEYTAB, PRINCIPAL], env=env, check=True, timeout=30)

    assert subprocess.run(["klist", "-s"], env=env, timeout=30).returncode == 0


def test_spark_reads_back_an_iceberg_table_written_through_the_metastore(
    spark: "SparkSession", iceberg_table: str
) -> None:
    rows = spark.sql(f"SELECT id, name FROM {iceberg_table} ORDER BY id").collect()

    assert [tuple(row) for row in rows] == [(1, "one"), (2, "two")]
    files = [
        urlparse(row.file_path)
        for row in spark.sql(f"SELECT file_path FROM {iceberg_table}.files").collect()
    ]
    assert files
    for file in files:
        assert file.scheme == "file"
        assert Path(file.path).parent == WAREHOUSE / "e2e_check.db" / "numbers" / "data"
        assert Path(file.path).is_file()


def test_metastore_database_lists_the_iceberg_table(iceberg_table: str) -> None:
    engine = sa.create_engine(METASTORE_DB, connect_args={"connect_timeout": 10})
    try:
        with engine.connect() as connection:
            table_type = connection.execute(
                sa.text(
                    "SELECT p.PARAM_VALUE FROM TBLS t"
                    " JOIN DBS d ON d.DB_ID = t.DB_ID"
                    " JOIN TABLE_PARAMS p ON p.TBL_ID = t.TBL_ID"
                    " WHERE d.NAME = 'e2e_check' AND t.TBL_NAME = 'numbers'"
                    " AND p.PARAM_KEY = 'table_type'"
                )
            ).scalar_one()
    finally:
        engine.dispose()

    assert table_type == "ICEBERG"


def test_spark_reads_the_source_table_over_jdbc(spark: "SparkSession") -> None:
    orders = spark.read.jdbc(
        SOURCE_JDBC,
        "orders",
        properties={
            "user": "source",
            "password": "source",
            "driver": "com.mysql.cj.jdbc.Driver",
        },
    )

    assert orders.count() == 3
