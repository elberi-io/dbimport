"""An import of one table in the configuration database, and its import
operation connected to the fakes of tests/sqlcapture.py."""

import copy
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import sqlalchemy as sa

from dbimport.config_db import common_config
from dbimport.operations import import_operations
from tests.clock import STORED_NOW
from tests.configdb import insert_row, set_driver_path
from tests.sqlcapture import (
    CatalogTable,
    FakeCatalog,
    FakeHiveCursor,
    FakeSpark,
    Warehouse,
)

HIVE_DB = "testdb"
HIVE_TABLE = "orders"
DBALIAS = "test_mysql"
SPARK = {"import_tool": "spark", "etl_engine": "spark"}
MERGE = {"import_phase_type": "full", "etl_phase_type": "merge"}
HISTORY = {"import_phase_type": "full", "etl_phase_type": "merge_history_audit"}
INCREMENTAL = {
    "import_phase_type": "incr",
    "etl_phase_type": "insert",
    "incr_column": "id",
    "incr_mode": "append",
}
# name, Hive type, source primary key position, imported, comment
COLUMNS = [
    ("id", "bigint", 1, 1, "Order number"),
    ("customer", "varchar(50)", None, 1, None),
    ("updated", "timestamp", None, 1, "Last change"),
    ("internal_note", "string", None, 0, None),
]
# COLUMNS as an import with the Spark engine stores them: Iceberg has no
# char or varchar (import_config.save_column_data).
SPARK_COLUMNS = [
    ("customer", "string", *column[2:]) if column[0] == "customer" else column
    for column in COLUMNS
]


@dataclass
class Scenario:
    run: Callable[[import_operations.Operation], None]
    table: Mapping[str, object] = field(default_factory=dict)
    config: Mapping[str, int] = field(default_factory=dict)
    # Tables in the catalog before the run, by role: target, history, delete,
    # import.
    existing: Mapping[str, CatalogTable] = field(default_factory=dict)
    # Spark statements that fail, by a part of their text, with the message.
    failing: Mapping[str, str] = field(default_factory=dict)


def _add_import(conn: sa.Connection, scenario: Scenario) -> None:
    set_driver_path(conn, "MySQL")
    insert_row(
        conn,
        "jdbc_connections",
        dbalias=DBALIAS,
        jdbc_url="jdbc:mysql://source.example:3306/sourcedb",
    )
    common_config.Config().encrypt_user_password(DBALIAS, "user", "secret")
    for key, value in scenario.config.items():
        updated = conn.execute(
            sa.text(
                "UPDATE configuration SET valueInt = :value WHERE configKey = :key"
            ),
            {"value": value, "key": key},
        )
        assert updated.rowcount == 1, key
    insert_row(
        conn,
        "import_tables",
        **{
            "hive_db": HIVE_DB,
            "hive_table": HIVE_TABLE,
            "dbalias": DBALIAS,
            "source_schema": "src",
            "source_table": "orders",
            "import_phase_type": "full",
            "etl_phase_type": "truncate_insert",
            "comment": "Orders of the shop",
            "last_update_from_source": STORED_NOW,
            **scenario.table,
        },
    )
    table_id = conn.execute(
        sa.text("SELECT table_id FROM import_tables WHERE hive_table = :table"),
        {"table": HIVE_TABLE},
    ).scalar_one()
    spark = scenario.table.get("etl_engine") == "spark"
    columns = SPARK_COLUMNS if spark else COLUMNS
    for order, (name, column_type, pk, imported, comment) in enumerate(columns, 1):
        insert_row(
            conn,
            "import_columns",
            table_id=table_id,
            hive_db=HIVE_DB,
            hive_table=HIVE_TABLE,
            column_name=name,
            source_column_name=name,
            column_type=column_type,
            source_column_type=column_type,
            column_order=order,
            source_primary_key=pk,
            include_in_import=imported,
            comment=comment,
            last_update_from_source=STORED_NOW,
        )


def import_operation(
    conn: sa.Connection, warehouse: Warehouse, scenario: Scenario
) -> import_operations.Operation:
    """The import operation of HIVE_DB.HIVE_TABLE as the import command
    builds it, connected to the fake catalog, HiveServer2 and Spark."""
    _add_import(conn, scenario)
    operation = import_operations.Operation(HIVE_DB, HIVE_TABLE)
    config = operation.import_config
    assert config is not None
    tables = {
        "target": (HIVE_DB, HIVE_TABLE),
        "history": (config.hive_history_db, config.hive_history_table),
        "delete": (config.hive_delete_db, config.hive_delete_table),
        "import": (config.hive_import_db, config.hive_import_table),
    }
    for role, state in scenario.existing.items():
        warehouse.tables[tables[role]] = copy.deepcopy(state)
    # mypy infers metastore from its first assignment; there is no catalog
    # protocol yet.
    operation.common_operations.metastore = FakeCatalog(warehouse)  # type: ignore[assignment]
    operation.common_operations.hive_cursor = FakeHiveCursor(warehouse)
    operation.spark = FakeSpark(warehouse, scenario.failing)
    return operation
