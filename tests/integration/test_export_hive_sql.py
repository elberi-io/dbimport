"""SQL an export sends to Hive before and after the data moves: the export
temp table, the range of an incremental export, and the queries of the
validation, the latter also on the target database.

Characterization tests: the expected files pin what DBImport sends today,
also where it is odd.
"""

from collections.abc import Callable

import pytest
import sqlalchemy as sa

from dbimport.operations import export_operations
from tests.exportsetup import (
    COLUMN_SETTINGS,
    TARGETS,
    Scenario,
    export_operation,
)
from tests.sqlcapture import Answer, CatalogColumn, Warehouse, check_expected_sql

# An exported type that differs from the Hive type, string.
TARGET_TYPES: dict[str, dict[str, object]] = {
    **COLUMN_SETTINGS,
    "note": {"target_column_type": "varchar(100)"},
}
# The temp table that matches the Hive table and TARGET_TYPES.
MATCHING_TEMP = [
    CatalogColumn("id", "bigint", "Order number"),
    CatalogColumn("customer", "varchar(50)"),
    CatalogColumn("code", "char(3)"),
    CatalogColumn("amount", "decimal(10,2)", "Order amount"),
    CatalogColumn("price", "double"),
    CatalogColumn("qty", "int"),
    CatalogColumn("small", "tinyint"),
    CatalogColumn("paid", "boolean"),
    CatalogColumn("created", "timestamp", "Created at"),
    CatalogColumn("note", "varchar(100)"),
]
# qty had no exported name yet, id was int, amount had another comment,
# created did not exist, and a column that is no longer exported is still
# there.
CHANGED_TEMP = [
    CatalogColumn("id", "int", "Order number"),
    *MATCHING_TEMP[1:3],
    CatalogColumn("amount", "decimal(10,2)", "Amount"),
    MATCHING_TEMP[4],
    CatalogColumn("quantity", "int"),
    *MATCHING_TEMP[6:8],
    MATCHING_TEMP[9],
    CatalogColumn("legacy", "int"),
]
# customer was called client, was shorter and was the last column.
MOVED_TEMP = [
    MATCHING_TEMP[0],
    *MATCHING_TEMP[2:],
    CatalogColumn("client", "varchar(20)"),
]

INCREMENTAL = {
    "export_type": "incr",
    "incr_column": "created",
    "incr_maxvalue": "2026-05-01 00:00:00",
}
MAX_CREATED = Answer("select max(", ("_c0",), ("2026-06-01 10:00:00",))
HIVE_COUNT = Answer("as rowcount", ("rowcount",), (3,))
TARGET_COUNT = Answer("select count(1)", ("count",), (3,))
CUSTOM_QUERY = {
    "validationMethod": "customQuery",
    "validationCustomQueryHiveSQL": (
        "select sum(amount) from ${HIVE_DB}.${HIVE_TABLE} where paid"
    ),
    "validationCustomQueryTargetSQL": (
        "select sum(amount) from ${TARGET_SCHEMA}.${TARGET_TABLE} where paid"
    ),
}
SUM = Answer("select sum(", ("sum",), (42,))


def _run_stages(
    operation: export_operations.Operation,
    stages: list[tuple[int, list[Callable[[], object]]]],
) -> None:
    operation.get_stage()
    for stage, steps in stages:
        assert operation.run_stage(stage)
        for step in steps:
            step()


def fill_temp_table(operation: export_operations.Operation) -> None:
    """Stages 100 and 103-105 of export_cli."""
    _run_stages(
        operation,
        [
            (100, [operation.get_hive_table_schema]),
            (
                103,
                [
                    operation.create_export_temp_table,
                    operation.update_export_temp_table,
                ],
            ),
            (104, [operation.truncate_export_temp_table]),
            (105, [operation.insert_data_into_export_temp_table]),
        ],
    )


def prepare_temp_table(operation: export_operations.Operation) -> None:
    """Stages 100 and 103 of export_cli."""
    _run_stages(
        operation,
        [
            (100, [operation.get_hive_table_schema]),
            (
                103,
                [
                    operation.create_export_temp_table,
                    operation.update_export_temp_table,
                ],
            ),
        ],
    )


def incremental_sqoop_export(operation: export_operations.Operation) -> None:
    """Stages 150, 155, 156 and 161 of export_cli."""
    _run_stages(
        operation,
        [
            (150, [operation.get_hive_table_schema]),
            (155, [operation.fetch_incr_min_maxvalue]),
            (156, [operation.insert_data_into_export_temp_table]),
            (161, _validation(operation)),
        ],
    )


def incremental_spark_export(operation: export_operations.Operation) -> None:
    """Stages 150, 155 and 161 of export_cli."""
    _run_stages(
        operation,
        [
            (150, [operation.get_hive_table_schema]),
            (155, [operation.fetch_incr_min_maxvalue]),
            (161, _validation(operation)),
        ],
    )


def validation(operation: export_operations.Operation) -> None:
    """Stage 111 of export_cli."""
    _run_stages(operation, [(111, _validation(operation))])


def _validation(
    operation: export_operations.Operation,
) -> list[Callable[[], object]]:
    return [
        operation.get_hive_table_validation_data,
        operation.get_target_table_validation_data,
        operation.validate_export,
    ]


SCENARIOS = {
    "temp_table_first_export": Scenario(
        fill_temp_table, TARGETS["mysql"], columns=TARGET_TYPES
    ),
    "temp_table_changed": Scenario(
        prepare_temp_table,
        TARGETS["mysql"],
        columns=TARGET_TYPES,
        existing_temp=CHANGED_TEMP,
    ),
    "temp_table_moved_rename": Scenario(
        prepare_temp_table,
        TARGETS["mysql"],
        columns=TARGET_TYPES,
        existing_temp=MOVED_TEMP,
    ),
    "temp_table_forced_for_spark": Scenario(
        prepare_temp_table,
        TARGETS["mysql"],
        columns=TARGET_TYPES,
        table={"export_tool": "spark", "forceCreateTempTable": 1},
    ),
    "incremental_sqoop": Scenario(
        incremental_sqoop_export,
        TARGETS["mysql"],
        table={**INCREMENTAL, "incr_validation_method": "incr"},
        hive_answers=[MAX_CREATED, HIVE_COUNT],
        target_answers=[TARGET_COUNT],
    ),
    "incremental_spark_full_validation": Scenario(
        incremental_spark_export,
        TARGETS["mysql"],
        table={
            **INCREMENTAL,
            "export_tool": "spark",
            "sql_where_addition": "paid or price > 0",
        },
        hive_answers=[MAX_CREATED, HIVE_COUNT],
        target_answers=[TARGET_COUNT],
    ),
    "custom_validation_query": Scenario(
        validation,
        TARGETS["mysql"],
        table={
            **CUSTOM_QUERY,
            "export_tool": "spark",
            "sql_where_addition": "id > 1000",
        },
        hive_answers=[SUM],
        target_answers=[SUM],
    ),
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_export_sends_expected_hive_sql(
    clean_config_db: None,
    db_connection: sa.Connection,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
) -> None:
    scenario = SCENARIOS[name]
    warehouse = Warehouse()
    operation = export_operation(db_connection, warehouse, scenario, monkeypatch)

    scenario.run(operation)

    check_expected_sql(f"export_hive/{name}", warehouse.recorded_sql())
