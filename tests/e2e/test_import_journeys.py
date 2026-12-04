"""Import journeys run through DBImport's console scripts: a full import, an
incremental import after a failed run, and the Airflow DAG of an import
table (compose.e2e.yaml, DEVELOPMENT.md)."""

from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import sqlalchemy as sa

from tests.configdb import insert_row
from tests.e2e.environment import CONNECTION, Run

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

# MySQL DATETIME has no time zone; with timestamp_with_timezone 0 (the
# default) DBImport writes it as TIMESTAMP_NTZ, read back as a naive datetime.
Order = tuple[int, str, Decimal, datetime]
ORDERS: list[Order] = [
    (1, "alpha", Decimal("10.50"), datetime.fromisoformat("2026-01-01 10:00:00")),
    (2, "beta", Decimal("20.00"), datetime.fromisoformat("2026-01-02 11:00:00")),
    (3, "gamma", Decimal("30.25"), datetime.fromisoformat("2026-01-03 12:00:00")),
]
NEW_ORDER: Order = (
    4,
    "delta",
    Decimal("40.00"),
    datetime.fromisoformat("2026-01-04 13:00:00"),
)
FULL = {
    "import_phase_type": "full",
    "etl_phase_type": "truncate_insert",
    "import_tool": "spark",
    "etl_engine": "spark",
    "mappers": 1,
}
INCREMENTAL = FULL | {
    "import_phase_type": "incr",
    "etl_phase_type": "insert",
    "incr_column": "order_id",
    "incr_mode": "append",
}
# What the resumed run prints with dynamic_allocation false (known bug).
KNOWN_RESUME_ERROR = (
    "TypeError: '<' not supported between instances of 'NoneType' and 'int'"
)


def create_source_table(source_db: sa.Engine, name: str, rows: list[Order]) -> None:
    with source_db.begin() as conn:
        conn.execute(sa.text(f"DROP TABLE IF EXISTS {name}"))
        conn.execute(
            sa.text(
                f"CREATE TABLE {name} (order_id INT NOT NULL PRIMARY KEY,"
                " customer VARCHAR(64) NOT NULL, amount DECIMAL(10, 2) NOT NULL,"
                " updated_at DATETIME NOT NULL)"
            )
        )
        add_source_rows(conn, name, rows)


def add_source_rows(conn: sa.Connection, name: str, rows: list[Order]) -> None:
    for row in rows:
        conn.execute(
            sa.text(f"INSERT INTO {name} VALUES (:id, :customer, :amount, :updated)"),
            dict(zip(("id", "customer", "amount", "updated"), row, strict=True)),
        )


def add_import_table(
    config_db: sa.Engine, hive_db: str, source_table: str, **values: object
) -> None:
    with config_db.begin() as conn:
        insert_row(
            conn,
            "import_tables",
            hive_db=hive_db,
            hive_table="orders",
            dbalias=CONNECTION,
            source_schema="source",
            source_table=source_table,
            **values,
        )


def target_rows(spark: "SparkSession", hive_db: str) -> list[Order]:
    rows = spark.sql(
        "SELECT order_id, customer, amount, updated_at"
        f" FROM hive.{hive_db}.orders ORDER BY order_id"
    )
    return [
        (int(row.order_id), str(row.customer), row.amount, row.updated_at)
        for row in rows.collect()
    ]


def stored_stage(config_db: sa.Engine, hive_db: str) -> int | None:
    with config_db.connect() as conn:
        stage = conn.execute(
            sa.text(
                "SELECT stage FROM import_stage"
                " WHERE hive_db = :db AND hive_table = 'orders'"
            ),
            {"db": hive_db},
        ).scalar_one_or_none()
    return None if stage is None else int(stage)


def stored_range(config_db: sa.Engine, hive_db: str) -> tuple[object, object]:
    with config_db.connect() as conn:
        row = conn.execute(
            sa.text(
                "SELECT incr_minvalue, incr_maxvalue FROM import_tables"
                " WHERE hive_db = :db AND hive_table = 'orders'"
            ),
            {"db": hive_db},
        ).one()
    return row.incr_minvalue, row.incr_maxvalue


def test_full_import_copies_the_source_table_to_an_iceberg_table(
    config_db: sa.Engine,
    source_db: sa.Engine,
    spark: "SparkSession",
    dbimport: Run,
    unique: Callable[[str], str],
) -> None:
    source_table, hive_db = unique("full_orders"), unique("e2e_full")
    create_source_table(source_db, source_table, ORDERS)
    spark.sql(f"CREATE NAMESPACE hive.{hive_db}")
    add_import_table(config_db, hive_db, source_table, **FULL)

    dbimport("dbimport-import", "-h", hive_db, "-t", "orders")

    assert target_rows(spark, hive_db) == ORDERS
    assert stored_stage(config_db, hive_db) is None


def test_incremental_import_after_a_failed_run_resumes_and_adds_new_rows(
    config_db: sa.Engine,
    source_db: sa.Engine,
    spark: "SparkSession",
    dbimport: Run,
    unique: Callable[[str], str],
) -> None:
    source_table, hive_db = unique("incr_orders"), unique("e2e_incr")
    create_source_table(source_db, source_table, ORDERS)
    add_import_table(config_db, hive_db, source_table, **INCREMENTAL)

    # The target database does not exist yet: the run stops after the
    # import phase, at the check of the target database.
    failed = dbimport("dbimport-import", "-h", hive_db, "-t", "orders", check=False)
    assert failed.returncode == 1
    assert stored_stage(config_db, hive_db) == 1149

    spark.sql(f"CREATE NAMESPACE hive.{hive_db}")
    dbimport("dbimport-import", "-h", hive_db, "-t", "orders")
    assert target_rows(spark, hive_db) == ORDERS

    with source_db.begin() as conn:
        add_source_rows(conn, source_table, [NEW_ORDER])
    dbimport("dbimport-import", "-h", hive_db, "-t", "orders")

    assert target_rows(spark, hive_db) == [*ORDERS, NEW_ORDER]
    assert stored_stage(config_db, hive_db) is None


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="#270: a re-run of stage 3160 copies the cleared pending range"
    " over the stored incremental range",
)
def test_rerun_of_stage_3160_keeps_the_stored_incremental_range(
    config_db: sa.Engine,
    source_db: sa.Engine,
    spark: "SparkSession",
    dbimport: Run,
    unique: Callable[[str], str],
) -> None:
    source_table, hive_db = unique("rerun_orders"), unique("e2e_rerun")
    create_source_table(source_db, source_table, ORDERS)
    spark.sql(f"CREATE NAMESPACE hive.{hive_db}")
    add_import_table(config_db, hive_db, source_table, **INCREMENTAL)
    dbimport("dbimport-import", "-h", hive_db, "-t", "orders")
    stored = stored_range(config_db, hive_db)
    # A crash after stage 3160 saved the range and before the run ended
    # leaves the stage at 3160.
    with config_db.begin() as conn:
        conn.execute(
            sa.text(
                "INSERT INTO import_stage"
                " (hive_db, hive_table, stage, stage_description, stage_time)"
                " VALUES (:db, 'orders', 3160, 'Saving pending incremental values',"
                " UTC_TIMESTAMP())"
            ),
            {"db": hive_db},
        )

    dbimport("dbimport-import", "-h", hive_db, "-t", "orders")

    assert stored_range(config_db, hive_db) == stored


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="#326: with dynamic_allocation false, start_spark compares"
    " sql_sessions, which only the import phase sets, so a run that resumes"
    " after it fails with TypeError",
)
def test_import_resumed_after_the_import_phase_with_fixed_executors_completes(
    config_db: sa.Engine,
    source_db: sa.Engine,
    spark: "SparkSession",
    dbimport: Run,
    unique: Callable[[str], str],
    fixed_executors_config: Path,
) -> None:
    source_table, hive_db = unique("fixed_orders"), unique("e2e_fixed")
    create_source_table(source_db, source_table, ORDERS)
    add_import_table(config_db, hive_db, source_table, **INCREMENTAL)
    failed = dbimport(
        "dbimport-import",
        "-h",
        hive_db,
        "-t",
        "orders",
        check=False,
        config=fixed_executors_config,
    )
    if failed.returncode != 1:
        pytest.fail(f"the run without the target database exited {failed.returncode}")
    spark.sql(f"CREATE NAMESPACE hive.{hive_db}")

    resumed = dbimport(
        "dbimport-import",
        "-h",
        hive_db,
        "-t",
        "orders",
        check=False,
        config=fixed_executors_config,
    )

    output = resumed.stdout + resumed.stderr
    if resumed.returncode != 0 and KNOWN_RESUME_ERROR not in output:
        pytest.fail(f"the resumed run failed for another reason:\n{output}")
    assert resumed.returncode == 0, output


def test_airflow_dag_generation_writes_a_dag_that_imports_the_table(
    config_db: sa.Engine,
    dbimport: Run,
    unique: Callable[[str], str],
    tmp_path: Path,
) -> None:
    hive_db, dag_name = unique("e2e_dag"), unique("e2e_import_dag")
    add_import_table(config_db, hive_db, "orders", **FULL)
    with config_db.begin() as conn:
        insert_row(
            conn,
            "airflow_import_dags",
            dag_name=dag_name,
            filter_hive=f"{hive_db}.*",
            schedule_interval="None",
        )

    dbimport(
        "dbimport-manage",
        "--airflowGenerate",
        f"--airflowDAG={dag_name}",
        f"--airflowDAGFolder={tmp_path}",
    )

    dag_file = tmp_path / f"{dag_name}.py"
    dag = dag_file.read_text()
    compile(dag, str(dag_file), "exec")
    assert f"/bin/import -h {hive_db} -t orders" in dag
