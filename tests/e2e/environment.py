"""Names and addresses of the services in compose.e2e.yaml, as the runner
sees them. Throwaway credentials for local use."""

import subprocess
from collections.abc import Callable
from pathlib import Path

KEYTAB = "/keytabs/dbimport.keytab"
PRINCIPAL = "dbimport@DBIMPORT.TEST"
JARS = Path("/opt/e2e/jars")
ICEBERG_JAR = JARS / "iceberg-spark-runtime-4.1_2.13-1.12.0.jar"
MYSQL_JAR = JARS / "mysql-connector-j-26.10.0.jar"
WAREHOUSE = Path("/warehouse")
METASTORE_DB = "mysql+pymysql://hive:hive@mysql:3306/metastore"
SOURCE_DB = "mysql+pymysql://source:source@mysql:3306/source"
SOURCE_JDBC = "jdbc:mysql://mysql:3306/source"
# The connection alias the tests store for the source database.
CONNECTION = "e2e_source"
# The default of the configuration key import_staging_database.
STAGING_DATABASE = "etl_import_staging"

# The dbimport fixture: runs a DBImport console script.
Run = Callable[..., subprocess.CompletedProcess[str]]
