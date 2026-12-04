"""Fixtures of the end-to-end tests (compose.e2e.yaml, DEVELOPMENT.md).

DBImport runs through its console scripts in subprocesses, with a
configuration file for this environment. The tests set up rows and read
results with SQL, and read Iceberg tables with their own Spark session.
Names carry a suffix per test run, because the services keep their data
between runs until `down -v`.
"""

import configparser
import json
import os
import secrets
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import sqlalchemy as sa

from tests.configdb import insert_row
from tests.e2e.environment import (
    CONNECTION,
    ICEBERG_JAR,
    JARS,
    KEYTAB,
    METASTORE_DB,
    MYSQL_JAR,
    PRINCIPAL,
    SOURCE_DB,
    SOURCE_JDBC,
    STAGING_DATABASE,
    Run,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

RUN = secrets.token_hex(3)

# Settings of this environment on top of the test configuration that
# tests/conftest.py writes (database host from DBIMPORT_TEST_DB_HOST, a
# new key pair).
E2E_SETTINGS = {
    "Kerberos": {"keytab": KEYTAB, "principal": PRINCIPAL},
    "Metastore": {
        "metastore_type": "hive_direct",
        "hive_metastore_alchemy_conn": METASTORE_DB,
    },
    "Spark": {
        "spark_major_version": "4",
        "path_append": "",
        "jar_files": str(ICEBERG_JAR),
        "py_files": "",
        "packages": "",
        "master": "local[2]",
        "dynamic_allocation": "true",
    },
}


def _write_config(
    path: Path, settings: dict[str, dict[str, str]] = E2E_SETTINGS
) -> Path:
    parser = configparser.ConfigParser(interpolation=None)
    parser.read(os.environ["DBIMPORT_CONFIGFILE"])
    for section, values in settings.items():
        for key, value in values.items():
            parser[section][key] = value
    with path.open("w") as config_file:
        parser.write(config_file)
    return path


@pytest.fixture(scope="session")
def e2e_config(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return _write_config(tmp_path_factory.mktemp("e2e") / "dbimport.cfg")


@pytest.fixture(scope="session")
def fixed_executors_config(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The e2e configuration with [Spark] dynamic_allocation = false."""
    settings = E2E_SETTINGS | {
        "Spark": E2E_SETTINGS["Spark"] | {"dynamic_allocation": "false"}
    }
    path = tmp_path_factory.mktemp("e2e") / "dbimport.cfg"
    return _write_config(path, settings)


@pytest.fixture(scope="session")
def dbimport(e2e_config: Path) -> Run:
    """Runs a DBImport console script with the e2e configuration (or the
    given config file); fails the test if it exits non-zero unless
    check=False."""

    def run(
        *args: str,
        stdin: str | None = None,
        check: bool = True,
        config: Path = e2e_config,
    ) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            list(args),
            env=os.environ | {"DBIMPORT_CONFIGFILE": str(config)},
            input=stdin,
            capture_output=True,
            text=True,
            timeout=900,
        )
        if check and result.returncode != 0:
            pytest.fail(
                f"{' '.join(args)} exited {result.returncode}:\n"
                f"{result.stdout}\n{result.stderr}"
            )
        return result

    return run


@pytest.fixture(scope="session")
def config_db(dbimport: Run, e2e_config: Path) -> Iterator[sa.Engine]:
    """The configuration database at the newest schema, with the MySQL
    driver of the runner and the connection to the source database. The
    address is the one DBImport reads from the e2e configuration."""
    dbimport("dbimport-setup", "--upgradeDB")
    database = configparser.ConfigParser(interpolation=None)
    database.read(e2e_config)
    url = sa.URL.create(
        "mysql+pymysql",
        username=database["Database"]["mysql_username"],
        password=database["Database"]["mysql_password"],
        host=database["Database"]["mysql_hostname"],
        port=int(database["Database"]["mysql_port"]),
        database=database["Database"]["mysql_database"],
    )
    engine = sa.create_engine(url, connect_args={"connect_timeout": 10})
    with engine.begin() as conn:
        conn.execute(
            sa.text(
                "UPDATE jdbc_connections_drivers"
                " SET driver = 'com.mysql.cj.jdbc.Driver', classpath = :jar"
                " WHERE database_type = 'MySQL' AND version = 'default'"
            ),
            {"jar": str(MYSQL_JAR)},
        )
        conn.execute(
            sa.text("DELETE FROM jdbc_connections WHERE dbalias = :alias"),
            {"alias": CONNECTION},
        )
        insert_row(
            conn,
            "jdbc_connections",
            dbalias=CONNECTION,
            jdbc_url=SOURCE_JDBC,
        )
    credentials = {"connection": CONNECTION, "username": "source", "password": "source"}
    dbimport(
        "dbimport-manage",
        "--encryptCredentials",
        "--jsonInput",
        stdin=json.dumps(credentials) + "\n",
    )
    yield engine
    engine.dispose()


@pytest.fixture(scope="session")
def source_db() -> Iterator[sa.Engine]:
    engine = sa.create_engine(SOURCE_DB, connect_args={"connect_timeout": 10})
    yield engine
    engine.dispose()


@pytest.fixture(scope="session")
def spark() -> Iterator["SparkSession"]:
    from pyspark.sql import SparkSession

    # The settings of import_operations.Operation.start_spark for hive_direct;
    # the metastore URI comes from spark-defaults.conf, as on a cluster. Hadoop
    # security is off here, so Spark ignores the Kerberos settings: Kerberos
    # is covered by the kinit test, the ticket check of dbimport-import and
    # its request to the Spark UI.
    session = (
        SparkSession.builder.master("local[2]")
        .appName("DBImport e2e tests")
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
    session.sql(f"CREATE NAMESPACE IF NOT EXISTS hive.{STAGING_DATABASE}")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def unique() -> Callable[[str], str]:
    """Adds the suffix of this test run to a name."""
    return lambda name: f"{name}_{RUN}"
