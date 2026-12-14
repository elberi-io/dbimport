"""SQL that merges the import table into the target table, and fills the
history and delete tables (etl_operations.merge_hive_tables), per import
phase and ETL engine.

Characterization tests: the expected files pin the SQL DBImport sends
today, also where it is odd.
"""

from collections.abc import Callable, Sequence

import pytest
import sqlalchemy as sa

from dbimport.operations import etl_operations, import_operations
from tests.importsetup import HISTORY, MERGE, SPARK, Scenario, import_operation
from tests.sqlcapture import CatalogColumn, CatalogTable, Warehouse, check_expected_sql

MERGE_TIME = "2026-06-01 10:00:00.000000"
INCREMENTAL = {"incr_column": "id", "incr_mode": "append"}
INCR_MERGE = {**INCREMENTAL, "import_phase_type": "incr", "etl_phase_type": "merge"}
INCR_HISTORY = {**INCR_MERGE, "etl_phase_type": "merge_history_audit"}
FLASHBACK = {
    "import_tool": "sqoop",
    "import_phase_type": "oracle_flashback",
    "etl_phase_type": "merge",
}
FLASHBACK_HISTORY = {**FLASHBACK, "etl_phase_type": "merge_history_audit"}
CHANGE_TRACKING = {
    "import_phase_type": "mssql_change_tracking",
    "etl_phase_type": "merge",
}
CHANGE_TRACKING_HISTORY = {**CHANGE_TRACKING, "etl_phase_type": "merge_history_audit"}

SOURCE_COLUMNS = ["id", "customer", "updated"]
MERGE_COLUMNS = ["datalake_iud", "datalake_insert", "datalake_update"]


def _table(*names: str) -> CatalogTable:
    return CatalogTable(columns=[CatalogColumn(name, "string") for name in names])


def _tables(
    *, target: Sequence[str] = (), source: Sequence[str] = ()
) -> dict[str, CatalogTable]:
    """The target table with the merge columns and extra, and the import
    table with the source columns and extra."""
    return {
        "target": _table(*SOURCE_COLUMNS, *MERGE_COLUMNS, *target),
        "import": _table(*SOURCE_COLUMNS, *source),
    }


def _merge(
    *,
    history: bool = False,
    delete: bool = False,
    import_table_argument: str | None = None,
    **flags: object,
) -> Callable[[import_operations.Operation], None]:
    """A merge_hive_tables call as import_cli makes it: the tables of the
    import, with or without the history and delete tables, the import
    table also as import_table_argument, and flags."""

    def run(operation: import_operations.Operation) -> None:
        config = operation.import_config
        assert config is not None
        tables: dict[str, object] = {}
        if history:
            tables["history_db"] = config.hive_history_db
            tables["history_table"] = config.hive_history_table
        if delete:
            tables["target_delete_db"] = config.hive_delete_db
            tables["target_delete_table"] = config.hive_delete_table
        if import_table_argument is not None:
            tables[import_table_argument] = config.hive_import_table
        etl_operations.Operation(config.hive_db, config.hive_table).merge_hive_tables(
            source_db=config.hive_import_db,
            source_table=config.hive_import_table,
            target_db=config.hive_db,
            target_table=config.hive_table,
            source_is_import_table=True,
            merge_time=MERGE_TIME,
            datalake_source=config.datalake_source,
            pk_columns=config.get_pk_columns(pk_for_merge=True),
            **tables,
            **flags,
        )

    return run


# The calls of import_cli. Stages 3257, 3208, 3306, 3357: soft_delete as
# the import table sets it for the full imports, None for the incremental
# ones.
FULL_MERGE = _merge(
    delete=True,
    create_history_audit=False,
    source_is_incremental=False,
    soft_delete=False,
)
FULL_MERGE_SOFT_DELETE = _merge(
    delete=True,
    create_history_audit=False,
    source_is_incremental=False,
    soft_delete=True,
)
FULL_HISTORY = _merge(
    history=True,
    delete=True,
    create_history_audit=True,
    source_is_incremental=False,
    soft_delete=False,
)
INCR_MERGE_CALL = _merge(
    create_history_audit=False, source_is_incremental=True, soft_delete=None
)
INCR_HISTORY_CALL = _merge(
    history=True,
    create_history_audit=True,
    source_is_incremental=True,
    soft_delete=None,
)
# Stages 3406 and 3557.
FLASHBACK_MERGE = _merge(
    create_history_audit=False,
    source_is_incremental=True,
    oracle_flashback_source=True,
    soft_delete=None,
    change_data_tracking_initial_load=False,
)
FLASHBACK_HISTORY_CALL = _merge(
    history=True,
    import_table_argument="oracle_flashback_import_table",
    create_history_audit=True,
    source_is_incremental=True,
    oracle_flashback_source=True,
    soft_delete=None,
    change_data_tracking_initial_load=False,
)


def _change_tracking(
    history: bool, initial_load: bool
) -> Callable[[import_operations.Operation], None]:
    """Stages 3607 and 3658; the initial load is the run without
    incr_maxvalue."""
    return _merge(
        history=history,
        delete=history,
        import_table_argument=(
            "mssql_change_tracking_import_table" if history else None
        ),
        create_history_audit=history,
        source_is_incremental=not initial_load,
        mssql_change_tracking_source=True,
        soft_delete=False,
        change_data_tracking_initial_load=initial_load,
    )


SOFT_DELETE = {"soft_delete_during_merge": 1}
SOURCE = {"datalake_source": "erp"}

SCENARIOS = {
    "hive_full_merge": Scenario(FULL_MERGE, table=MERGE, existing=_tables()),
    "hive_full_merge_soft_delete": Scenario(
        FULL_MERGE_SOFT_DELETE,
        table={**MERGE, **SOFT_DELETE},
        existing=_tables(target=["datalake_delete"]),
    ),
    "hive_full_merge_with_datalake_source": Scenario(
        FULL_MERGE,
        table={**MERGE, **SOURCE},
        existing=_tables(target=["dbimport_source"]),
    ),
    "hive_full_history": Scenario(FULL_HISTORY, table=HISTORY, existing=_tables()),
    "hive_incr_merge": Scenario(INCR_MERGE_CALL, table=INCR_MERGE, existing=_tables()),
    "hive_incr_history": Scenario(
        INCR_HISTORY_CALL, table=INCR_HISTORY, existing=_tables()
    ),
    "hive_oracle_flashback_merge": Scenario(
        FLASHBACK_MERGE,
        table=FLASHBACK,
        existing=_tables(source=["datalake_flashback_operation"]),
    ),
    "hive_oracle_flashback_history": Scenario(
        FLASHBACK_HISTORY_CALL,
        table=FLASHBACK_HISTORY,
        existing=_tables(source=["datalake_flashback_operation"]),
    ),
    "hive_mssql_change_tracking_merge_initial_load": Scenario(
        _change_tracking(history=False, initial_load=True),
        table=CHANGE_TRACKING,
        existing=_tables(source=["datalake_mssql_changetrack_operation"]),
    ),
    "hive_mssql_change_tracking_merge": Scenario(
        _change_tracking(history=False, initial_load=False),
        table=CHANGE_TRACKING,
        existing=_tables(source=["datalake_mssql_changetrack_operation"]),
    ),
    "hive_mssql_change_tracking_history_initial_load": Scenario(
        _change_tracking(history=True, initial_load=True),
        table=CHANGE_TRACKING_HISTORY,
        existing=_tables(source=["datalake_mssql_changetrack_operation"]),
    ),
    "hive_mssql_change_tracking_history": Scenario(
        _change_tracking(history=True, initial_load=False),
        table=CHANGE_TRACKING_HISTORY,
        existing=_tables(source=["datalake_mssql_changetrack_operation"]),
    ),
    "spark_full_merge": Scenario(
        FULL_MERGE, table={**SPARK, **MERGE}, existing=_tables()
    ),
    "spark_full_merge_soft_delete": Scenario(
        FULL_MERGE_SOFT_DELETE,
        table={**SPARK, **MERGE, **SOFT_DELETE},
        existing=_tables(target=["datalake_delete"]),
    ),
    "spark_full_history": Scenario(
        FULL_HISTORY, table={**SPARK, **HISTORY}, existing=_tables()
    ),
    "spark_incr_merge": Scenario(
        INCR_MERGE_CALL, table={**SPARK, **INCR_MERGE}, existing=_tables()
    ),
    "spark_incr_history": Scenario(
        INCR_HISTORY_CALL, table={**SPARK, **INCR_HISTORY}, existing=_tables()
    ),
}


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_merge_sends_expected_sql(
    clean_config_db: None, db_connection: sa.Connection, name: str
) -> None:
    scenario = SCENARIOS[name]
    warehouse = Warehouse()
    operation = import_operation(db_connection, warehouse, scenario)

    scenario.run(operation)

    check_expected_sql(f"import_merge/{name}", warehouse.recorded_sql())


@pytest.mark.parametrize(
    "existing",
    [
        pytest.param(
            {
                "target": _table("order_id", "customer", "updated", *MERGE_COLUMNS),
                "import": _table(*SOURCE_COLUMNS),
            },
            id="primary_key_not_in_target",
        ),
        pytest.param(
            {"target": _table("id", *MERGE_COLUMNS), "import": _table("id")},
            id="only_primary_key_columns",
        ),
    ],
)
def test_merge_without_mergeable_columns_exits(
    clean_config_db: None,
    db_connection: sa.Connection,
    existing: dict[str, CatalogTable],
) -> None:
    scenario = Scenario(FULL_MERGE, table=MERGE, existing=existing)
    warehouse = Warehouse()
    operation = import_operation(db_connection, warehouse, scenario)

    with pytest.raises(SystemExit) as exit_info:
        scenario.run(operation)

    assert exit_info.value.code == 1
    assert warehouse.statements == []
