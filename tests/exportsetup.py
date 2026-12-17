"""An export of one Hive table in the configuration database, and its
export operation connected to the fakes of tests/sqlcapture.py."""

import copy
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field

import pytest
import sqlalchemy as sa

from dbimport.config_db import common_config
from dbimport.operations import common_operations, export_operations
from tests.configdb import insert_row, set_driver_path
from tests.sqlcapture import (
    Answer,
    CatalogColumn,
    CatalogTable,
    FakeCatalog,
    FakeHiveCursor,
    FakeJdbcCursor,
    FakeTarget,
    Warehouse,
)


@dataclass(frozen=True)
class Target:
    """The target database: its jdbc_connections_drivers.database_type and
    JDBC URL."""

    database_type: str
    jdbc_url: str


TARGETS = {
    "mssql": Target(
        "SQL Server", "jdbc:sqlserver://target.example:1433;database=targetdb"
    ),
    "oracle": Target(
        "Oracle",
        "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)"
        "(HOST=target.example)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=targetdb)))",
    ),
    "mysql": Target("MySQL", "jdbc:mysql://target.example:3306/targetdb"),
    "postgresql": Target(
        "PostgreSQL", "jdbc:postgresql://target.example:5432/targetdb"
    ),
    "db2_udb": Target("DB2 UDB", "jdbc:db2://target.example:50000/targetdb"),
    "snowflake": Target(
        "Snowflake",
        "jdbc:snowflake://account.snowflakecomputing.com/?db=targetdb&warehouse=wh",
    ),
}

HIVE_DB = "testdb"
HIVE_TABLE = "orders"
DBALIAS = "test_target"
TARGET_TABLE = "orders"
# The exported Hive table: one column of each type that a target dialect
# converts.
HIVE_COLUMNS = [
    CatalogColumn("id", "bigint", "Order number"),
    CatalogColumn("customer", "varchar(50)"),
    CatalogColumn("code", "char(3)"),
    CatalogColumn("amount", "decimal(10,2)", "Order amount"),
    CatalogColumn("price", "double"),
    CatalogColumn("quantity", "int"),
    CatalogColumn("small", "tinyint"),
    CatalogColumn("paid", "boolean"),
    CatalogColumn("created", "timestamp", "Created at"),
    CatalogColumn("note", "string"),
    CatalogColumn("internal", "string"),
]
# export_columns settings by column name, kept when the schema stage reads
# the Hive columns: an exported name, and a column left out.
COLUMN_SETTINGS: dict[str, dict[str, object]] = {
    "quantity": {"target_column_name": "qty"},
    "internal": {"include_in_export": 0},
}
TABLE_EXISTS = Answer("select count(", ("count",), (1,))
TABLE_MISSING = Answer("select count(", ("count",), (0,))


@dataclass
class Scenario:
    run: Callable[[export_operations.Operation], None]
    target: Target
    target_schema: str = "dbo"
    columns: Mapping[str, Mapping[str, object]] = field(
        default_factory=lambda: COLUMN_SETTINGS
    )
    # The columns of the target table before the run, as the read of the
    # target table definition returns them; None if there is no target
    # table.
    existing_target: Sequence[CatalogColumn] | None = None
    # export_tables settings.
    table: Mapping[str, object] = field(default_factory=dict)
    # The columns of the export temp table in Hive before the run; None if
    # there is none.
    existing_temp: Sequence[CatalogColumn] | None = None
    hive_answers: Sequence[Answer] = ()
    # Answers of the target database before the one to "does it exist".
    target_answers: Sequence[Answer] = ()


def _add_export(conn: sa.Connection, scenario: Scenario) -> None:
    set_driver_path(conn, scenario.target.database_type)
    insert_row(
        conn, "jdbc_connections", dbalias=DBALIAS, jdbc_url=scenario.target.jdbc_url
    )
    common_config.Config().encrypt_user_password(DBALIAS, "user", "secret")
    insert_row(
        conn,
        "export_tables",
        **{
            "dbalias": DBALIAS,
            "target_schema": scenario.target_schema,
            "target_table": TARGET_TABLE,
            "hive_db": HIVE_DB,
            "hive_table": HIVE_TABLE,
            "export_type": "full",
            "export_tool": "sqoop",
            **scenario.table,
        },
    )
    table_id = conn.execute(
        sa.text("SELECT table_id FROM export_tables WHERE dbalias = :alias"),
        {"alias": DBALIAS},
    ).scalar_one()
    for order, column in enumerate(HIVE_COLUMNS):
        if column.name in scenario.columns:
            insert_row(
                conn,
                "export_columns",
                table_id=table_id,
                column_name=column.name,
                column_type=column.type,
                column_order=order,
                last_update_from_hive="2026-01-01 00:00:00",
                **scenario.columns[column.name],
            )


def export_operation(
    conn: sa.Connection,
    warehouse: Warehouse,
    scenario: Scenario,
    monkeypatch: pytest.MonkeyPatch,
) -> export_operations.Operation:
    """The export operation of HIVE_DB.HIVE_TABLE as the export command
    builds it, connected to the fake catalog, HiveServer2 and target
    database. Each read of the target table definition is recorded."""
    _add_export(conn, scenario)
    warehouse.tables[(HIVE_DB, HIVE_TABLE)] = CatalogTable(
        columns=copy.deepcopy(HIVE_COLUMNS)
    )
    common = common_operations.Operation()
    # mypy infers metastore from its first assignment; there is no catalog
    # protocol yet.
    common.metastore = FakeCatalog(warehouse)  # type: ignore[assignment]
    common.hive_cursor = FakeHiveCursor(warehouse, scenario.hive_answers)
    operation = export_operations.Operation(
        DBALIAS, scenario.target_schema, TARGET_TABLE
    )
    if scenario.existing_temp is not None:
        config = operation.export_config
        temp_table = (config.hive_export_temp_db, config.hive_export_temp_table)
        warehouse.tables[temp_table] = CatalogTable(
            columns=copy.deepcopy(list(scenario.existing_temp))
        )
    target_config = operation.export_config.common_config
    assert target_config is not None
    existing = scenario.existing_target
    target = FakeTarget(existing or [])
    target_config.jdbc_cursor = FakeJdbcCursor(
        warehouse,
        [*scenario.target_answers, TABLE_MISSING if existing is None else TABLE_EXISTS],
        target,
    )

    def read_definition(
        source_schema: str, source_table: str, print_info: bool = True
    ) -> None:
        warehouse.record("target schema read", f"{source_schema}.{source_table}")
        target_config.source_columns_df = target.definition()

    monkeypatch.setattr(target_config, "get_jdbc_table_definition", read_definition)
    return operation
