"""SQL that brings the primary and foreign keys of an import's target
table in line with the source (import_operations), per ETL engine.

Characterization tests: the expected files pin the SQL DBImport sends
today, also where it is odd.
"""

import pytest
import sqlalchemy as sa

from dbimport.operations import import_operations
from tests.clock import STORED_NOW
from tests.configdb import insert_row
from tests.importsetup import (
    DBALIAS,
    HIVE_DB,
    HIVE_TABLE,
    SPARK,
    Scenario,
    import_operation,
)
from tests.sqlcapture import (
    CatalogForeignKey,
    CatalogTable,
    Warehouse,
    check_expected_sql,
)

REF_TABLE = "customers"
# The name DBImport gives the foreign key from the configuration.
FK_NAME = f"{HIVE_DB}__{HIVE_TABLE}__fk__{REF_TABLE}__customer"
FOREIGN_KEY = CatalogForeignKey(FK_NAME, ["customer"], HIVE_DB, REF_TABLE, ["id"])


def _update_pk(operation: import_operations.Operation) -> None:
    operation.update_pk_on_target_table()


def _update_fk(operation: import_operations.Operation) -> None:
    operation.update_fk_on_target_table()


def _target(table: CatalogTable) -> dict[str, CatalogTable]:
    return {"target": table}


SCENARIOS = {
    "pk/hive_matches": Scenario(
        _update_pk, existing=_target(CatalogTable(pk_name="pk", pk=["id"]))
    ),
    "pk/hive_missing": Scenario(_update_pk, existing=_target(CatalogTable())),
    "pk/hive_differs": Scenario(
        _update_pk, existing=_target(CatalogTable(pk_name="old_pk", pk=["customer"]))
    ),
    "pk/hive_override_with_two_columns": Scenario(
        _update_pk,
        table={"pk_column_override": "id, Customer"},
        existing=_target(CatalogTable(pk_name="pk", pk=["id"])),
    ),
    "pk/spark": Scenario(_update_pk, table=SPARK, existing=_target(CatalogTable())),
    "fk/hive_matches": Scenario(
        _update_fk, existing=_target(CatalogTable(foreign_keys=[FOREIGN_KEY]))
    ),
    "fk/hive_missing": Scenario(_update_fk, existing=_target(CatalogTable())),
    "fk/hive_not_in_source": Scenario(
        _update_fk,
        existing=_target(
            CatalogTable(
                foreign_keys=[
                    FOREIGN_KEY,
                    CatalogForeignKey(
                        "old_fk", ["updated"], HIVE_DB, "calendar", ["day"]
                    ),
                ]
            )
        ),
    ),
    "fk/hive_disabled": Scenario(
        _update_fk, table={"create_foreign_keys": 0}, existing=_target(CatalogTable())
    ),
    "fk/spark": Scenario(_update_fk, table=SPARK, existing=_target(CatalogTable())),
}


def _add_foreign_key(conn: sa.Connection) -> None:
    """orders.customer references customers.id, an import of its own."""
    insert_row(
        conn,
        "import_tables",
        hive_db=HIVE_DB,
        hive_table=REF_TABLE,
        dbalias=DBALIAS,
        source_schema="src",
        source_table=REF_TABLE,
        last_update_from_source=STORED_NOW,
    )
    ids: dict[str, int] = {
        row.hive_table: row.table_id
        for row in conn.execute(
            sa.text("SELECT hive_table, table_id FROM import_tables")
        )
    }
    insert_row(
        conn,
        "import_columns",
        table_id=ids[REF_TABLE],
        hive_db=HIVE_DB,
        hive_table=REF_TABLE,
        column_name="id",
        source_column_name="id",
        column_type="bigint",
        source_column_type="bigint",
        column_order=1,
        last_update_from_source=STORED_NOW,
    )
    column_ids: dict[str, int] = {
        f"{row.hive_table}.{row.column_name}": row.column_id
        for row in conn.execute(
            sa.text("SELECT hive_table, column_name, column_id FROM import_columns")
        )
    }
    insert_row(
        conn,
        "import_foreign_keys",
        table_id=ids[HIVE_TABLE],
        column_id=column_ids[f"{HIVE_TABLE}.customer"],
        fk_index=1,
        fk_table_id=ids[REF_TABLE],
        fk_column_id=column_ids[f"{REF_TABLE}.id"],
        key_position=1,
    )


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_update_keys_sends_expected_sql(
    clean_config_db: None, db_connection: sa.Connection, name: str
) -> None:
    scenario = SCENARIOS[name]
    warehouse = Warehouse()
    operation = import_operation(db_connection, warehouse, scenario)
    _add_foreign_key(db_connection)
    warehouse.tables[(HIVE_DB, REF_TABLE)] = CatalogTable()

    scenario.run(operation)

    check_expected_sql(f"import_keys/{name}", warehouse.recorded_sql())


def test_update_keys_without_referenced_table_sends_no_sql(
    clean_config_db: None, db_connection: sa.Connection
) -> None:
    scenario = Scenario(_update_fk, existing=_target(CatalogTable()))
    warehouse = Warehouse()
    operation = import_operation(db_connection, warehouse, scenario)
    _add_foreign_key(db_connection)

    scenario.run(operation)

    assert warehouse.statements == []
