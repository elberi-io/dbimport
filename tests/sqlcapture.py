"""Fakes for the Hive catalog, HiveServer2 and Spark that record the SQL
DBImport sends, and the check against the expected SQL files.

The expected files in tests/fixtures/sql/ are generated: to change them,
run the tests with DBIMPORT_UPDATE_EXPECTED_SQL=1 and review the diff.
"""

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace

from pyhive import exc
from TCLIService.ttypes import TOperationState

EXPECTED_SQL_DIR = Path(__file__).resolve().parent / "fixtures" / "sql"
UPDATE_EXPECTED_SQL = os.environ.get("DBIMPORT_UPDATE_EXPECTED_SQL") == "1"

_DROP_TABLE = re.compile(r"drop table if exists (?:\w+\.)?`([^`]+)`\.`([^`]+)`")


@dataclass
class CatalogTable:
    external: bool = False
    iceberg: bool = False


@dataclass
class Warehouse:
    """Tables of the fake catalog and the SQL sent to Hive and Spark, in
    order, each as (engine, statement)."""

    tables: dict[tuple[str, str], CatalogTable] = field(default_factory=dict)
    statements: list[tuple[str, str]] = field(default_factory=list)

    def record(self, engine: str, statement: str) -> None:
        self.statements.append((engine, statement))
        # A dropped table is gone from the metastore, so the next
        # check_table of the caller must not find it.
        dropped = _DROP_TABLE.match(statement)
        if dropped:
            self.tables.pop((dropped.group(1), dropped.group(2)), None)

    def recorded_sql(self) -> str:
        return "".join(
            f"-- {engine}\n{statement};\n\n" for engine, statement in self.statements
        )


class FakeCatalog:
    """The catalog methods of HiveMetastoreDirect that the code under test
    calls, answered from a Warehouse."""

    def __init__(self, warehouse: Warehouse) -> None:
        self._warehouse = warehouse

    def check_table(self, hive_db: str, hive_table: str) -> bool:
        return (hive_db, hive_table) in self._warehouse.tables

    def is_table_external(self, hive_db: str, hive_table: str) -> bool:
        return self._warehouse.tables[(hive_db, hive_table)].external

    def is_table_external_iceberg_format(self, hive_db: str, hive_table: str) -> bool:
        table = self._warehouse.tables[(hive_db, hive_table)]
        return table.external and table.iceberg


class FakeHiveCursor:
    """A PyHive cursor whose statements finish at once without a result
    set, as DDL and DML do on HiveServer2."""

    def __init__(self, warehouse: Warehouse) -> None:
        self._warehouse = warehouse

    def execute(self, operation: str, async_: bool = False) -> None:
        self._warehouse.record("hive", operation)

    def poll(self) -> SimpleNamespace:
        # Field names of the Thrift structs TGetOperationStatusResp and
        # TProgressUpdateResp.
        return SimpleNamespace(
            operationState=TOperationState.FINISHED_STATE,
            progressUpdateResponse=SimpleNamespace(headerNames=[], rows=[]),
        )

    def fetch_logs(self) -> list[str]:
        return []

    def fetchall(self) -> list[tuple[object, ...]]:
        raise exc.ProgrammingError("No result set")

    def close(self) -> None:
        pass


class FakeSpark:
    """A SparkSession that records the statements given to sql()."""

    def __init__(self, warehouse: Warehouse) -> None:
        self._warehouse = warehouse

    def sql(self, statement: str) -> None:
        self._warehouse.record("spark", statement)


def check_expected_sql(name: str, generated: str) -> None:
    """Compare generated with tests/fixtures/sql/<name>.sql."""
    expected_file = EXPECTED_SQL_DIR / f"{name}.sql"
    if UPDATE_EXPECTED_SQL:
        expected_file.parent.mkdir(parents=True, exist_ok=True)
        expected_file.write_text(generated)
    assert generated == expected_file.read_text()
