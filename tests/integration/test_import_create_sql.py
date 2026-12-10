"""SQL that creates the target, history and delete tables of an import
(import_operations), per ETL engine.

Characterization tests: the expected files pin the SQL DBImport sends
today, also where it is odd.
"""

from collections.abc import Callable, Mapping

import pytest
import sqlalchemy as sa

from dbimport.common.exceptions import UndevelopedFeatureError
from dbimport.operations import import_operations
from tests.importsetup import (
    HISTORY,
    INCREMENTAL,
    MERGE,
    SPARK,
    Scenario,
    import_operation,
)
from tests.sqlcapture import CatalogTable, Warehouse, check_expected_sql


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


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_create_table_sends_expected_sql(
    clean_config_db: None, db_connection: sa.Connection, name: str
) -> None:
    scenario = SCENARIOS[name]
    warehouse = Warehouse()
    operation = import_operation(db_connection, warehouse, scenario)

    scenario.run(operation)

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
    operation = import_operation(db_connection, warehouse, scenario)

    with pytest.raises(UndevelopedFeatureError):
        scenario.run(operation)

    assert warehouse.statements == []
