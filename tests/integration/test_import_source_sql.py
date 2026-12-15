"""SQL and commands that read the source table: the source SELECT, the
incremental WHERE, the split and boundary queries, as the Spark JDBC
read and the sqoop command get them, and the row count queries of the
validation, per source database.

Characterization tests: the expected files pin what DBImport sends today,
also where it is odd.
"""

import sys
from collections.abc import Callable, Sequence
from types import SimpleNamespace

import pandas as pd
import pytest
import sqlalchemy as sa

from dbimport.common.exceptions import InvalidConfigurationError
from dbimport.operations import import_operations
from tests.clock import NOW
from tests.importsetup import COLUMNS, MYSQL, Scenario, Source, import_operation
from tests.sqlcapture import (
    Answer,
    FakeSubprocess,
    Warehouse,
    check_expected_sql,
    pyspark_stub_modules,
)

SOURCES = {
    "mssql": Source(
        "SQL Server", "jdbc:sqlserver://source.example:1433;database=sourcedb"
    ),
    "oracle": Source(
        "Oracle",
        "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)"
        "(HOST=source.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=sourcedb)))",
    ),
    "postgresql": Source(
        "PostgreSQL", "jdbc:postgresql://source.example:5432/sourcedb"
    ),
    "progress": Source(
        "Progress DB",
        "jdbc:datadirect:openedge://source.example:5555;databaseName=sourcedb",
    ),
    "db2_udb": Source("DB2 UDB", "jdbc:db2://source.example:50000/sourcedb"),
    "db2_as400": Source("DB2 AS400", "jdbc:as400://source.example:446/sourcedb"),
    "snowflake": Source(
        "Snowflake",
        "jdbc:snowflake://account.snowflakecomputing.com/?db=sourcedb&warehouse=wh",
    ),
    "informix": Source(
        "Informix",
        "jdbc:informix-sqli://source.example:9088/sourcedb:INFORMIXSERVER=srv;DELIMIDENT=Y",
    ),
    "sql_anywhere": Source("SQL Anywhere", "jdbc:sybase:Tds:source.example:2638"),
}

# The primary key as the last schema read stored it; four SQL sessions.
SPARK = {"import_tool": "spark", "generated_pk_columns": "id", "mappers": 4}
SQOOP = {**SPARK, "import_tool": "sqoop"}
APPEND = {
    "import_phase_type": "incr",
    "etl_phase_type": "insert",
    "incr_column": "id",
    "incr_mode": "append",
}
LASTMODIFIED = {**APPEND, "incr_column": "updated", "incr_mode": "lastmodified"}
NEXT_APPEND = {**APPEND, "incr_maxvalue": "500"}
NEXT_LASTMODIFIED = {**LASTMODIFIED, "incr_maxvalue": "2026-05-01 00:00:00.000000"}
FLASHBACK = {
    **SQOOP,
    "import_phase_type": "oracle_flashback",
    "etl_phase_type": "merge",
}
CHANGE_TRACKING = {
    **SPARK,
    "import_phase_type": "mssql_change_tracking",
    "etl_phase_type": "merge",
}
WHERE_ADDITION = {"sqoop_sql_where_addition": "customer <> 'test'"}

COUNT = Answer("count", ("count",), (3,))
BOUNDARIES = Answer("min(", ("min", "max"), (1, 1000))
MAX_ID = Answer("max(", ("max",), (1000,))
MAX_UPDATED = Answer("max(", ("max",), ("2026-06-01 10:00:00.123456",))
ANSWERS = (BOUNDARIES, MAX_ID, COUNT)
TARGET_COUNT = (Answer("count(1) as rowcount", ("rowcount",), (3,)),)
FLASHBACK_ANSWERS = (
    Answer("CURRENT_SCN", ("CURRENT_SCN",), (5000,)),
    Answer("OLDEST_FLASHBACK_SCN", ("OLDEST_FLASHBACK_SCN",), (100,)),
    Answer("COUNT(1)", ("COUNT(1)",), (3,)),
    Answer("AND 1 = 0", (), ()),
    *ANSWERS,
)
CHANGE_TRACKING_ANSWERS = (
    Answer("CHANGE_TRACKING_MIN_VALID_VERSION", ("MINVERSION",), (10,)),
    *ANSWERS,
)

Run = Callable[[import_operations.Operation], None]


def _import_data(
    operation: import_operations.Operation, *, sqoop_stage: int, spark_stage: int
) -> None:
    config = operation.import_config
    assert config is not None
    if config.import_tool == "sqoop":
        assert operation.run_stage(sqoop_stage)
        operation.run_sqoop_import(pk_only_import=False)
    else:
        assert operation.run_stage(spark_stage)
        operation.run_spark_import(pk_only_import=False)


def full_import(operation: import_operations.Operation) -> None:
    """Stages 1012-1014 of import_cli."""
    operation.get_stage()
    assert operation.run_stage(1012)
    operation.get_jdbc_table_validation_data()
    _import_data(operation, sqoop_stage=1013, spark_stage=1014)


def incremental_import(operation: import_operations.Operation) -> None:
    """Stages 1112-1120 of import_cli, then the row count of the target
    table that the ETL phase validates."""
    operation.get_stage()
    config = operation.import_config
    assert config is not None
    config.save_incr_min_value()
    _import_data(operation, sqoop_stage=1112, spark_stage=1113)
    if operation.sqoop_incr_no_new_rows:
        return
    assert operation.run_stage(1120)
    operation.get_jdbc_table_validation_data()
    operation.get_target_table_row_count()


def flashback_import(operation: import_operations.Operation) -> None:
    """Stages 1210-1220 of import_cli, then the row count of the target
    table."""
    operation.get_stage()
    assert operation.run_stage(1210)
    _read_source_schema(operation)
    assert operation.run_stage(1211)
    operation.check_oracle_flashback_scn_number()
    _import_data(operation, sqoop_stage=1215, spark_stage=1216)
    assert operation.run_stage(1220)
    operation.get_jdbc_table_validation_data()
    operation.get_target_table_row_count()


def change_tracking_import(operation: import_operations.Operation) -> None:
    """Stages 1262-1270 of import_cli."""
    operation.get_stage()
    config = operation.import_config
    assert config is not None
    assert operation.run_stage(1262)
    config.check_mssql_change_tracking_min_valid_version()
    _import_data(operation, sqoop_stage=1264, spark_stage=1265)
    assert operation.run_stage(1270)
    operation.get_jdbc_table_validation_data()


def _read_source_schema(
    operation: import_operations.Operation, *extra: tuple[str, str]
) -> None:
    """The part of the source schema stage that generates the query sqoop
    can use: the schema reader's frame of COLUMNS and extra (name, type)
    saved by save_column_data."""
    config = operation.import_config
    assert config is not None
    assert config.common_config is not None
    columns = [(name, column_type) for name, column_type, *_ in COLUMNS]
    config.common_config.source_columns_df = pd.DataFrame(
        [
            {
                "SOURCE_COLUMN_NAME": name,
                "SOURCE_COLUMN_TYPE": column_type,
                "SOURCE_COLUMN_COMMENT": None,
                "IS_NULLABLE": "YES",
                "SCHEMA_NAME": "src",
                "TABLE_NAME": "orders",
                "TABLE_COMMENT": None,
            }
            for name, column_type in [*columns, *extra]
        ]
    )
    config.save_column_data()


def _with_generated_query(run: Run) -> Run:
    """run after a schema read that found a column whose name sqoop
    cannot use, so that sqoop gets the generated query."""

    def run_with_query(operation: import_operations.Operation) -> None:
        operation.get_stage()
        _read_source_schema(operation, ("order date", "date"))
        run(operation)

    return run_with_query


def _per_source(
    prefix: str, run: Run, table: dict[str, object], names: list[str]
) -> dict[str, Scenario]:
    return {
        f"{prefix}_{name}": Scenario(
            run, table=table, source=SOURCES[name], source_answers=ANSWERS
        )
        for name in names
    }


def _incremental(
    table: dict[str, object],
    source: Source = MYSQL,
    source_answers: Sequence[Answer] = ANSWERS,
) -> Scenario:
    return Scenario(
        incremental_import,
        table=table,
        source=source,
        source_answers=source_answers,
        hive_answers=TARGET_COUNT,
    )


SCENARIOS = {
    **_per_source(
        "spark_full",
        full_import,
        SPARK,
        ["db2_as400", "db2_udb", "informix", "progress", "sql_anywhere"],
    ),
    **_per_source(
        "sqoop_full",
        full_import,
        SQOOP,
        [
            "db2_as400",
            "db2_udb",
            "informix",
            "oracle",
            "postgresql",
            "progress",
            "snowflake",
        ],
    ),
    "spark_full_one_session": Scenario(
        full_import, table={**SPARK, "mappers": 1}, source_answers=ANSWERS
    ),
    "spark_full_where_addition": Scenario(
        full_import, table={**SPARK, **WHERE_ADDITION}, source_answers=ANSWERS
    ),
    "spark_full_split_by_column": Scenario(
        full_import,
        table={**SPARK, "split_by_column": "updated"},
        source_answers=ANSWERS,
    ),
    "spark_full_split_by_pk_override": Scenario(
        full_import,
        table={**SPARK, "generated_pk_columns": None, "pk_column_override": "id"},
        source_answers=ANSWERS,
    ),
    "spark_full_without_split_column": Scenario(
        full_import,
        table={**SPARK, "generated_pk_columns": None},
        source_answers=ANSWERS,
    ),
    "sqoop_full_where_addition": Scenario(
        full_import, table={**SQOOP, **WHERE_ADDITION}, source_answers=ANSWERS
    ),
    "sqoop_full_split_by_column": Scenario(
        full_import,
        table={**SQOOP, "split_by_column": "updated"},
        source_answers=ANSWERS,
    ),
    "sqoop_full_split_by_in_sqoop_options": Scenario(
        full_import,
        table={**SQOOP, "sqoop_options": '--split-by "updated"'},
        source_answers=ANSWERS,
    ),
    "sqoop_full_without_split_column": Scenario(
        full_import,
        table={**SQOOP, "generated_pk_columns": None},
        source_answers=ANSWERS,
    ),
    "sqoop_full_generated_query": Scenario(
        _with_generated_query(full_import),
        table={**SQOOP, **WHERE_ADDITION},
        source_answers=ANSWERS,
    ),
    "spark_incr_append_first_run": _incremental({**SPARK, **APPEND}),
    "spark_incr_append": _incremental({**SPARK, **NEXT_APPEND}),
    "spark_incr_append_empty_source": _incremental(
        {**SPARK, **APPEND},
        source_answers=(
            Answer("max(", ("max",), (None,)),
            Answer("count", ("count",), (0,)),
        ),
    ),
    **{
        f"spark_incr_lastmodified_{name}": _incremental(
            {**SPARK, **NEXT_LASTMODIFIED},
            source=SOURCES[name],
            source_answers=(BOUNDARIES, MAX_UPDATED, COUNT),
        )
        for name in ["oracle", "snowflake"]
    },
    "spark_incr_lastmodified_where_addition_postgresql": _incremental(
        {
            **SPARK,
            **NEXT_LASTMODIFIED,
            "sqoop_sql_where_addition": "\"customer\" <> 'test'",
        },
        source=SOURCES["postgresql"],
        source_answers=(BOUNDARIES, MAX_UPDATED, COUNT),
    ),
    "spark_incr_lastmodified_incr_validation": _incremental(
        {**SPARK, **NEXT_LASTMODIFIED, "incr_validation_method": "incr"},
        source_answers=(BOUNDARIES, MAX_UPDATED, COUNT),
    ),
    "sqoop_incr_append": _incremental({**SQOOP, **NEXT_APPEND, **WHERE_ADDITION}),
    "sqoop_incr_lastmodified_mssql": _incremental(
        {**SQOOP, **NEXT_LASTMODIFIED},
        source=SOURCES["mssql"],
        source_answers=(BOUNDARIES, MAX_UPDATED, COUNT),
    ),
    "sqoop_incr_generated_query": Scenario(
        _with_generated_query(incremental_import),
        table={**SQOOP, **NEXT_APPEND, **WHERE_ADDITION},
        source_answers=ANSWERS,
        hive_answers=TARGET_COUNT,
    ),
    "sqoop_oracle_flashback_first_run": Scenario(
        flashback_import,
        table=FLASHBACK,
        source=SOURCES["oracle"],
        source_answers=FLASHBACK_ANSWERS,
        hive_answers=TARGET_COUNT,
    ),
    "sqoop_oracle_flashback": Scenario(
        flashback_import,
        table={**FLASHBACK, "incr_maxvalue": "4000", "incr_validation_method": "incr"},
        source=SOURCES["oracle"],
        source_answers=FLASHBACK_ANSWERS,
        hive_answers=TARGET_COUNT,
    ),
    "spark_mssql_change_tracking_initial_load": Scenario(
        change_tracking_import,
        table=CHANGE_TRACKING,
        source=SOURCES["mssql"],
        source_answers=CHANGE_TRACKING_ANSWERS,
    ),
    "spark_mssql_change_tracking": Scenario(
        change_tracking_import,
        table={**CHANGE_TRACKING, "incr_maxvalue": "20"},
        source=SOURCES["mssql"],
        source_answers=CHANGE_TRACKING_ANSWERS,
    ),
}


@pytest.fixture(autouse=True)
def _pyspark_stub(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, module in pyspark_stub_modules().items():
        monkeypatch.setitem(sys.modules, name, module)


def _recorded(
    monkeypatch: pytest.MonkeyPatch,
    conn: sa.Connection,
    scenario: Scenario,
    warehouse: Warehouse,
) -> import_operations.Operation:
    operation = import_operation(conn, warehouse, scenario)
    monkeypatch.setattr(import_operations, "subprocess", FakeSubprocess(warehouse))
    # The start of the import tool run becomes the last execution, which the
    # Oracle Flashback validation compares with.
    monkeypatch.setattr(import_operations, "time", SimpleNamespace(time=NOW.timestamp))
    return operation


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_source_read_sends_expected_sql(
    clean_config_db: None,
    db_connection: sa.Connection,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
) -> None:
    scenario = SCENARIOS[name]
    warehouse = Warehouse()
    operation = _recorded(monkeypatch, db_connection, scenario, warehouse)

    scenario.run(operation)

    config = operation.import_config
    assert config is not None
    assert config.common_config is not None
    tempdir = config.common_config.tempdir
    assert tempdir is not None
    check_expected_sql(
        f"import_source/{name}",
        warehouse.recorded_sql().replace(tempdir, "<tempdir>"),
    )


def test_split_by_column_and_split_by_in_sqoop_options_raises(
    clean_config_db: None,
    db_connection: sa.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scenario = Scenario(
        full_import,
        table={
            **SQOOP,
            "split_by_column": "updated",
            "sqoop_options": '--split-by "id"',
        },
        source_answers=ANSWERS,
    )
    warehouse = Warehouse()
    operation = _recorded(monkeypatch, db_connection, scenario, warehouse)

    with pytest.raises(InvalidConfigurationError, match="split-by"):
        scenario.run(operation)

    assert [engine for engine, _ in warehouse.statements] == ["jdbc"]
