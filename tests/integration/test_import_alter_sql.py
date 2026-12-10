"""SQL that brings existing target, history and delete tables of an import
in line with the source columns, and adds the DBImport columns
(import_operations), per ETL engine.

Characterization tests: the expected files pin the SQL DBImport sends
today, also where it is odd.
"""

import sys
from collections.abc import Mapping

import pytest
import sqlalchemy as sa

from dbimport.common.exceptions import SQLError
from dbimport.operations import import_operations
from tests.importsetup import (
    HISTORY,
    INCREMENTAL,
    MERGE,
    SPARK,
    Scenario,
    import_operation,
)
from tests.sqlcapture import (
    CatalogColumn,
    CatalogTable,
    Warehouse,
    check_expected_sql,
    pyspark_stub_modules,
)

Column = tuple[str, str, str | None]

# The imported columns of tests.importsetup as the catalog shows them when
# the table matches the source. Iceberg reports char and varchar as string
# (Spark 4.1.4 with the Hive metastore of compose.e2e.yaml).
HIVE_MATCHING: list[Column] = [
    ("id", "bigint", "Order number"),
    ("customer", "varchar(50)", None),
    ("updated", "timestamp", "Last change"),
]
ICEBERG_MATCHING: list[Column] = [
    ("id", "bigint", "Order number"),
    ("customer", "string", None),
    ("updated", "timestamp", "Last change"),
]
# The customer column was int in the source before; Iceberg cannot change
# int to string.
INCOMPATIBLE = [ICEBERG_MATCHING[0], ("customer", "int", None), ICEBERG_MATCHING[2]]
ALTER_INCOMPATIBLE = "alter table `hive`.`testdb`.`orders` alter column `customer` type"
# The message update_hive_table checks for to drop and add the column.
CAST_MESSAGE = (
    "Cannot update hive.testdb.orders field customer: int cannot be cast to string"
)
# The message of Spark 4.1.4 for the same change.
SPARK_41_MESSAGE = (
    "[NOT_SUPPORTED_CHANGE_COLUMN] ALTER TABLE ALTER/CHANGE COLUMN is not "
    "supported for changing `hive`.`testdb`.`orders`'s column `customer` with "
    'type "INT" to `customer` with type "STRING".'
)


def _hive(*columns: Column) -> CatalogTable:
    return CatalogTable(columns=[CatalogColumn(*column) for column in columns])


def _iceberg(*columns: Column) -> CatalogTable:
    return CatalogTable(
        external=True,
        iceberg=True,
        columns=[CatalogColumn(*column) for column in columns],
    )


def _changes(matching: list[Column]) -> dict[str, list[Column]]:
    """Changes of the source, each as the target table before the run."""
    id_column, customer, updated = matching
    return {
        "unchanged": [*matching, ("datalake_import", "timestamp", None)],
        "adds_column": [id_column, customer],
        "renames_column_in_place": [id_column, ("client", customer[1], None), updated],
        "renames_moved_column": [id_column, updated, ("client", customer[1], None)],
        "widens_type": [("id", "int", "Order number"), customer, updated],
        "changes_comments": [
            ("id", "bigint", "Old text"),
            ("customer", customer[1], "Not in the source"),
            updated,
        ],
    }


def _update_target(operation: import_operations.Operation) -> None:
    operation.update_target_table()


def _update_history(operation: import_operations.Operation) -> None:
    operation.update_history_table()


def _update_delete(operation: import_operations.Operation) -> None:
    operation.update_delete_table()


def _dbimport_columns(operation: import_operations.Operation) -> None:
    operation.add_hive_dbimport_columns(merge_operation=False)


def _dbimport_merge_columns(operation: import_operations.Operation) -> None:
    operation.add_hive_dbimport_columns(merge_operation=True)


def _dbimport_history_columns(operation: import_operations.Operation) -> None:
    operation.add_hive_dbimport_columns_to_history_table()


SCENARIOS = {
    **{
        f"target/hive_{change}": Scenario(
            _update_target, existing={"target": _hive(*columns)}
        )
        for change, columns in _changes(HIVE_MATCHING).items()
    },
    "target/hive_changes_varchar_length": Scenario(
        _update_target,
        existing={
            "target": _hive(
                HIVE_MATCHING[0], ("customer", "varchar(20)", None), HIVE_MATCHING[2]
            )
        },
    ),
    **{
        f"target/spark_{change}": Scenario(
            _update_target, table=SPARK, existing={"target": _iceberg(*columns)}
        )
        for change, columns in _changes(ICEBERG_MATCHING).items()
    },
    "target/spark_incompatible_type_full_drops_and_adds": Scenario(
        _update_target,
        table=SPARK,
        existing={"target": _iceberg(*INCOMPATIBLE)},
        failing={ALTER_INCOMPATIBLE: CAST_MESSAGE},
    ),
    "history/hive_adds_column": Scenario(
        _update_history,
        table=HISTORY,
        existing={
            "history": _hive(*HIVE_MATCHING[:2], ("datalake_iud", "char(1)", None))
        },
    ),
    "history/spark_adds_column": Scenario(
        _update_history,
        table={**SPARK, **HISTORY},
        existing={
            "history": _iceberg(*ICEBERG_MATCHING[:2], ("datalake_iud", "string", None))
        },
    ),
    "delete/hive_widens_type": Scenario(
        _update_delete,
        table=MERGE,
        existing={"delete": _hive(("id", "int", "Order number"))},
    ),
    "delete/spark_widens_type": Scenario(
        _update_delete,
        table={**SPARK, **MERGE},
        existing={"delete": _iceberg(("id", "int", "Order number"))},
    ),
    "dbimport_columns/hive_full_adds_import": Scenario(
        _dbimport_columns, existing={"target": _hive(*HIVE_MATCHING)}
    ),
    "dbimport_columns/hive_full_renames_insert_to_import": Scenario(
        _dbimport_columns,
        existing={
            "target": _hive(*HIVE_MATCHING, ("datalake_insert", "timestamp", None))
        },
    ),
    "dbimport_columns/hive_merge_adds_all": Scenario(
        _dbimport_merge_columns,
        table={**MERGE, "soft_delete_during_merge": 1, "datalake_source": "erp"},
        existing={"target": _hive(*HIVE_MATCHING)},
    ),
    "dbimport_columns/hive_merge_renames_import_to_insert": Scenario(
        _dbimport_merge_columns,
        table=MERGE,
        existing={
            "target": _hive(*HIVE_MATCHING, ("datalake_import", "timestamp", None))
        },
    ),
    "dbimport_columns/spark_full_adds_import": Scenario(
        _dbimport_columns, table=SPARK, existing={"target": _iceberg(*ICEBERG_MATCHING)}
    ),
    "dbimport_columns/spark_full_renames_insert_to_import": Scenario(
        _dbimport_columns,
        table=SPARK,
        existing={
            "target": _iceberg(
                *ICEBERG_MATCHING, ("datalake_insert", "timestamp", None)
            )
        },
    ),
    "dbimport_columns/spark_merge_adds_all": Scenario(
        _dbimport_merge_columns,
        table={
            **SPARK,
            **MERGE,
            "soft_delete_during_merge": 1,
            "datalake_source": "erp",
        },
        existing={"target": _iceberg(*ICEBERG_MATCHING)},
    ),
    "dbimport_columns/spark_merge_renames_import_to_insert": Scenario(
        _dbimport_merge_columns,
        table={**SPARK, **MERGE},
        existing={
            "target": _iceberg(
                *ICEBERG_MATCHING, ("datalake_import", "timestamp", None)
            )
        },
    ),
    "dbimport_columns/hive_history_adds_all": Scenario(
        _dbimport_history_columns,
        table={**HISTORY, "datalake_source": "erp"},
        existing={"history": _hive(*HIVE_MATCHING)},
    ),
    "dbimport_columns/spark_history_adds_all": Scenario(
        _dbimport_history_columns,
        table={**SPARK, **HISTORY, "datalake_source": "erp"},
        existing={"history": _iceberg(*ICEBERG_MATCHING)},
    ),
}


@pytest.fixture(autouse=True)
def _pyspark_stub(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, module in pyspark_stub_modules().items():
        monkeypatch.setitem(sys.modules, name, module)


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_alter_table_sends_expected_sql(
    clean_config_db: None, db_connection: sa.Connection, name: str
) -> None:
    scenario = SCENARIOS[name]
    warehouse = Warehouse()
    operation = import_operation(db_connection, warehouse, scenario)

    scenario.run(operation)

    check_expected_sql(f"import_alter/{name}", warehouse.recorded_sql())


@pytest.mark.parametrize(
    ("table", "message"),
    [
        pytest.param(SPARK, SPARK_41_MESSAGE, id="full_spark_41_message"),
        pytest.param({**SPARK, **INCREMENTAL}, CAST_MESSAGE, id="incremental"),
    ],
)
def test_alter_table_spark_incompatible_type_raises_without_dropping(
    clean_config_db: None,
    db_connection: sa.Connection,
    table: Mapping[str, object],
    message: str,
) -> None:
    scenario = Scenario(
        _update_target,
        table=table,
        existing={"target": _iceberg(*INCOMPATIBLE)},
        failing={ALTER_INCOMPATIBLE: message},
    )
    warehouse = Warehouse()
    operation = import_operation(db_connection, warehouse, scenario)

    with pytest.raises(SQLError):
        scenario.run(operation)

    assert warehouse.statements == [
        ("spark, failed", f"{ALTER_INCOMPATIBLE} string"),
    ]
