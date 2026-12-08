"""SQL that creates the target, history and delete tables of an import
(import_operations), per ETL engine.

Characterization tests: the expected files pin the SQL DBImport sends
today, also where it is odd.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import pytest
import sqlalchemy as sa

from dbimport.common.exceptions import UndevelopedFeatureError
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
    check_expected_sql,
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
    ("id", "int", 1, 1, "Order number"),
    ("customer", "varchar(50)", None, 1, None),
    ("updated", "timestamp", None, 1, "Last change"),
    ("internal_note", "string", None, 0, None),
]


@dataclass
class Scenario:
    create: Callable[[import_operations.Operation], None]
    table: Mapping[str, object] = field(default_factory=dict)
    config: dict[str, int] = field(default_factory=dict)
    # Tables in the catalog before the run, by role: target, history, delete.
    existing: dict[str, CatalogTable] = field(default_factory=dict)


def _target(operation: import_operations.Operation) -> None:
    operation.create_target_table()


def _history(operation: import_operations.Operation) -> None:
    operation.create_history_table()


def _delete(operation: import_operations.Operation) -> None:
    operation.create_delete_table()


SCENARIOS = {
    "target/hive_full_insert_only": Scenario(_target),
    "target/hive_full_orc": Scenario(_target, config={"hive_insert_only_tables": 0}),
    "target/hive_merge_with_datalake_source": Scenario(
        _target, table={**MERGE, "datalake_source": "erp"}
    ),
    "target/hive_merge_soft_delete_clustered": Scenario(
        _target,
        table={**MERGE, "soft_delete_during_merge": 1},
        config={"hive_acid_with_clusteredby": 1},
    ),
    "target/hive_full_replaces_external_table": Scenario(
        _target, existing={"target": CatalogTable(external=True)}
    ),
    "target/hive_keeps_managed_table": Scenario(
        _target, existing={"target": CatalogTable()}
    ),
    "target/hive_incremental_keeps_external_table": Scenario(
        _target, table=INCREMENTAL, existing={"target": CatalogTable(external=True)}
    ),
    "target/spark_full": Scenario(_target, table=SPARK),
    "target/spark_merge_soft_delete_with_datalake_source": Scenario(
        _target,
        table={
            **SPARK,
            **MERGE,
            "soft_delete_during_merge": 1,
            "datalake_source": "erp",
        },
    ),
    "target/spark_full_replaces_non_iceberg_table": Scenario(
        _target, table=SPARK, existing={"target": CatalogTable()}
    ),
    "target/spark_keeps_iceberg_table": Scenario(
        _target,
        table=SPARK,
        existing={"target": CatalogTable(external=True, iceberg=True)},
    ),
    "history/hive_insert_only": Scenario(_history, table=HISTORY),
    "history/hive_orc_with_datalake_source": Scenario(
        _history,
        table={**HISTORY, "datalake_source": "erp"},
        config={"hive_insert_only_tables": 0},
    ),
    "history/spark": Scenario(_history, table={**SPARK, **HISTORY}),
    "delete/hive_insert_only": Scenario(_delete, table=MERGE),
    "delete/hive_orc": Scenario(
        _delete, table=MERGE, config={"hive_insert_only_tables": 0}
    ),
    "delete/spark": Scenario(_delete, table={**SPARK, **MERGE}),
    "delete/spark_replaces_non_iceberg_table": Scenario(
        _delete,
        table={**SPARK, **MERGE},
        existing={"delete": CatalogTable()},
    ),
}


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
    for order, (name, column_type, pk, imported, comment) in enumerate(COLUMNS, 1):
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


def _operation(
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
    }
    for role, state in scenario.existing.items():
        warehouse.tables[tables[role]] = state
    # mypy infers metastore from its first assignment; there is no catalog
    # protocol yet.
    operation.common_operations.metastore = FakeCatalog(warehouse)  # type: ignore[assignment]
    operation.common_operations.hive_cursor = FakeHiveCursor(warehouse)
    operation.spark = FakeSpark(warehouse)
    return operation


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_create_table_sends_expected_sql(
    clean_config_db: None, db_connection: sa.Connection, name: str
) -> None:
    scenario = SCENARIOS[name]
    warehouse = Warehouse()
    operation = _operation(db_connection, warehouse, scenario)

    scenario.create(operation)

    check_expected_sql(f"import_create/{name}", warehouse.recorded_sql())


@pytest.mark.parametrize(
    ("create", "table"),
    [
        pytest.param(_target, {**SPARK, **INCREMENTAL}, id="target_incremental"),
        pytest.param(_history, {**SPARK, **HISTORY}, id="history"),
    ],
)
def test_create_table_spark_with_non_iceberg_table_raises(
    clean_config_db: None,
    db_connection: sa.Connection,
    create: Callable[[import_operations.Operation], None],
    table: Mapping[str, object],
) -> None:
    scenario = Scenario(
        create,
        table=table,
        existing={"target": CatalogTable(), "history": CatalogTable()},
    )
    warehouse = Warehouse()
    operation = _operation(db_connection, warehouse, scenario)

    with pytest.raises(UndevelopedFeatureError):
        scenario.create(operation)

    assert warehouse.statements == []
