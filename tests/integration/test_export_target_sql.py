"""SQL that creates and changes the target table of an export, per target
database: the CREATE TABLE with the converted column types, the TRUNCATE,
and the renames, added columns, type changes and comments that bring an
existing target table in line with the Hive table.

Characterization tests: the expected files pin what DBImport sends today,
also where it is odd. The target table reports the column types that
DBImport writes, so the files leave out statements that come from how a
database names a type.
"""

import logging
from collections.abc import Callable, Sequence

import pytest
import sqlalchemy as sa

from dbimport.operations import export_operations
from tests.exportsetup import (
    COLUMN_SETTINGS,
    TARGETS,
    Scenario,
    export_operation,
)
from tests.sqlcapture import CatalogColumn, Warehouse, check_expected_sql

# Oracle exports no string column; this one goes out as a CLOB.
ORACLE_SETTINGS: dict[str, dict[str, object]] = {
    **COLUMN_SETTINGS,
    "note": {"target_column_type": "varchar(5000)"},
}
# The exported columns in their order, and the comments the Hive table has.
EXPORTED = ["id", "customer", "code", "amount", "price", "qty"]
EXPORTED += ["small", "paid", "created", "note"]
COMMENTS = {"id": "Order number", "amount": "Order amount", "created": "Created at"}
# The exported column types as DBImport converts them, except that SQL
# Server reports varchar(max) as varchar(-1).
TARGET_TYPES = {
    "mssql": ["bigint", "varchar(50)", "char(3)", "decimal(10,2)", "real", "int"]
    + ["tinyint", "tinyint", "datetime", "varchar(-1)"],
    "oracle": ["NUMBER(19)", "VARCHAR2(50)", "CHAR(3)", "NUMBER(10,2)"]
    + ["BINARY_DOUBLE", "NUMBER", "NUMBER(3)", "NUMBER(1)", "DATE", "CLOB"],
    "mysql": ["bigint", "varchar(50)", "char(3)", "decimal(10,2)", "double", "int"]
    + ["tinyint", "boolean", "timestamp", "text"],
    "postgresql": ["bigint", "character varying(50)", "character(3)"]
    + ["numeric(10,2)", "double", "integer", "integer", "boolean"]
    + ["timestamp without time zone", "text"],
    "db2_udb": ["BIGINT", "VARCHAR(50)", "CHAR(3)", "DECIMAL(10,2)", "DOUBLE", "INT"]
    + ["TINYINT", "BOOLEAN", "TIMESTMP", "CLOB"],
    "snowflake": ["bigint", "TEXT(50)", "TEXT(3)", "decimal(10,2)", "double", "int"]
    + ["tinyint", "boolean", "TIMESTAMP_NTZ", "string"],
}
SMALLER_QTY = {
    "mssql": "smallint",
    "oracle": "NUMBER(5)",
    "mysql": "smallint",
    "postgresql": "smallint",
    "db2_udb": "SMALLINT",
    "snowflake": "smallint",
}
UPPERCASE = {"oracle", "db2_udb"}


def _matching_target(dialect: str) -> list[CatalogColumn]:
    upper = dialect in UPPERCASE
    return [
        CatalogColumn(name.upper() if upper else name, column_type, COMMENTS.get(name))
        for name, column_type in zip(EXPORTED, TARGET_TYPES[dialect], strict=True)
    ]


def _changed_target(dialect: str) -> list[CatalogColumn]:
    """A target table from before changes to the Hive table: customer was
    called cust, qty was smaller, amount had another comment, created did
    not exist, and a column that is no longer exported is still there."""
    upper = dialect in UPPERCASE
    columns = [
        column
        for column in _matching_target(dialect)
        if column.name.lower() != "created"
    ]
    for column in columns:
        if column.name.lower() == "customer":
            column.name = "CUST" if upper else "cust"
        elif column.name.lower() == "amount":
            column.comment = "Amount"
        elif column.name.lower() == "qty":
            column.type = SMALLER_QTY[dialect]
    columns.append(CatalogColumn("LEGACY" if upper else "legacy", columns[0].type))
    return columns


def _moved_target(dialect: str) -> list[CatalogColumn]:
    """A target table where customer is called client and is the last
    column."""
    columns = _matching_target(dialect)
    customer = columns.pop(1)
    customer.name = "CLIENT" if dialect in UPPERCASE else "client"
    return [*columns, customer]


def _run_stages(operation: export_operations.Operation, stages: Sequence[int]) -> None:
    steps: dict[int, Callable[[], object]] = {
        100: operation.get_hive_table_schema,
        106: operation.create_target_table,
        107: operation.truncate_jdbc_table,
        108: operation.update_target_table,
    }
    operation.get_stage()
    for stage in stages:
        assert operation.run_stage(stage)
        steps[stage]()


def create_target(operation: export_operations.Operation) -> None:
    _run_stages(operation, [100, 106, 107])


def update_target(operation: export_operations.Operation) -> None:
    _run_stages(operation, [100, 108])


def update_target_exits(operation: export_operations.Operation) -> None:
    with pytest.raises(SystemExit) as exit_info:
        update_target(operation)
    assert exit_info.value.code == 1


def _settings(dialect: str) -> dict[str, dict[str, object]]:
    return ORACLE_SETTINGS if dialect == "oracle" else COLUMN_SETTINGS


SCENARIOS = {
    **{
        f"create_{dialect}": Scenario(
            create_target,
            target,
            columns=_settings(dialect),
        )
        for dialect, target in TARGETS.items()
    },
    "create_mysql_without_schema": Scenario(
        create_target,
        TARGETS["mysql"],
        target_schema="-",
    ),
    **{
        f"update_{dialect}": Scenario(
            update_target,
            target,
            columns=_settings(dialect),
            existing_target=_changed_target(dialect),
        )
        for dialect, target in TARGETS.items()
    },
    **{
        f"update_moved_rename_{dialect}": Scenario(
            update_target_exits,
            TARGETS[dialect],
            existing_target=_moved_target(dialect),
        )
        for dialect in ["mssql", "mysql"]
    },
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_target_table_change_sends_expected_sql(
    clean_config_db: None,
    db_connection: sa.Connection,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
) -> None:
    scenario = SCENARIOS[name]
    warehouse = Warehouse()
    operation = export_operation(db_connection, warehouse, scenario, monkeypatch)

    scenario.run(operation)

    check_expected_sql(f"export_target/{name}", warehouse.recorded_sql())


def test_create_target_table_on_oracle_with_a_string_column_exits(
    clean_config_db: None,
    db_connection: sa.Connection,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    scenario = Scenario(create_target, TARGETS["oracle"])
    warehouse = Warehouse()
    operation = export_operation(db_connection, warehouse, scenario, monkeypatch)

    with pytest.raises(SystemExit), caplog.at_level(logging.ERROR):
        scenario.run(operation)

    assert "'note' with type 'string' to Oracle is not supported" in caplog.text
    assert [statement for _, statement in warehouse.statements] == [
        "select count(owner) from all_tables where owner = 'DBO' and table_name = 'ORDERS'"
    ]
