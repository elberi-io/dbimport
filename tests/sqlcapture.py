"""Fakes for the Hive catalog, HiveServer2 and Spark that record the SQL
DBImport sends, and the check against the expected SQL files.

The expected files in tests/fixtures/sql/ are generated: to change them,
run the tests with DBIMPORT_UPDATE_EXPECTED_SQL=1 and review the diff.
"""

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pandas as pd
from pyhive import exc
from TCLIService.ttypes import TOperationState

EXPECTED_SQL_DIR = Path(__file__).resolve().parent / "fixtures" / "sql"
UPDATE_EXPECTED_SQL = os.environ.get("DBIMPORT_UPDATE_EXPECTED_SQL") == "1"

_TYPE = r"(?P<type>\w+(?:\([^)]*\))?)"
_NAME = r"`?(?P<name>\w+)`?"
_DROP_TABLE = re.compile(r"drop table if exists (?:\w+\.)?`([^`]+)`\.`([^`]+)`")
_ALTER_TABLE = re.compile(
    r"alter table (?:`?\w+`?\.)?`(?P<db>[^`]+)`\.`(?P<table>[^`]+)` (?P<change>.*)",
    re.DOTALL,
)
_ADD_COLUMN = re.compile(
    rf"add columns \(\s*{_NAME} {_TYPE}(?: comment \"(?P<comment>[^\"]*)\")?\s*\)\s*",
    re.IGNORECASE,
)
_CHANGE_COLUMN = re.compile(
    rf"change column `?(?P<old>\w+)`? {_NAME} {_TYPE}"
    r"(?: comment \"(?P<comment>[^\"]*)\")?",
    re.IGNORECASE,
)
_RENAME_COLUMN = re.compile(rf"rename column `?(?P<old>\w+)`? to {_NAME}")
_ALTER_COLUMN_TYPE = re.compile(rf"alter column {_NAME} type {_TYPE}")
_ALTER_COLUMN_COMMENT = re.compile(
    rf"alter column {_NAME} comment \"(?P<comment>[^\"]*)\""
)
_DROP_COLUMN = re.compile(rf"drop column {_NAME}\s*")


@dataclass
class CatalogColumn:
    name: str
    type: str
    comment: str | None = None


@dataclass
class CatalogTable:
    external: bool = False
    iceberg: bool = False
    columns: list[CatalogColumn] = field(default_factory=list)

    def column(self, name: str) -> CatalogColumn:
        return next(column for column in self.columns if column.name == name)


@dataclass
class Warehouse:
    """Tables of the fake catalog and the SQL sent to Hive and Spark, in
    order, each as (engine, statement).

    The column changes in the recorded SQL are applied to the tables, as
    the metastore would show them to the next read. A Hive change column
    without a comment keeps the comment the column had.
    """

    tables: dict[tuple[str, str], CatalogTable] = field(default_factory=dict)
    statements: list[tuple[str, str]] = field(default_factory=list)

    def record(self, engine: str, statement: str) -> None:
        self.statements.append((engine, statement))
        dropped = _DROP_TABLE.match(statement)
        if dropped:
            self.tables.pop((dropped.group(1), dropped.group(2)), None)
        altered = _ALTER_TABLE.match(statement)
        if altered:
            table = self.tables[(altered["db"], altered["table"])]
            _apply_column_change(table, altered["change"])

    def recorded_sql(self) -> str:
        return "".join(
            f"-- {engine}\n{statement};\n\n" for engine, statement in self.statements
        )


def _apply_column_change(table: CatalogTable, change: str) -> None:
    if match := _ADD_COLUMN.fullmatch(change):
        table.columns.append(
            CatalogColumn(match["name"], match["type"], match["comment"])
        )
    elif match := _CHANGE_COLUMN.fullmatch(change):
        column = table.column(match["old"])
        column.name = match["name"]
        column.type = match["type"]
        if match["comment"] is not None:
            column.comment = match["comment"]
    elif match := _RENAME_COLUMN.fullmatch(change):
        table.column(match["old"]).name = match["name"]
    elif match := _ALTER_COLUMN_TYPE.fullmatch(change):
        table.column(match["name"]).type = match["type"]
    elif match := _ALTER_COLUMN_COMMENT.fullmatch(change):
        table.column(match["name"]).comment = match["comment"]
    elif match := _DROP_COLUMN.fullmatch(change):
        table.columns.remove(table.column(match["name"]))
    else:
        raise AssertionError(f"The fake catalog cannot apply: {change}")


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

    def get_columns(
        self,
        hive_db: str,
        hive_table: str,
        include_type: bool = False,
        include_comment: bool = False,
        include_idx: bool = False,
        force_column_uppercase: bool = False,
    ) -> pd.DataFrame:
        """The columns in their order, as HiveMetastoreDirect returns them."""
        table = self._warehouse.tables[(hive_db, hive_table)]
        result = pd.DataFrame(
            [
                (column.name, column.type, column.comment, idx)
                for idx, column in enumerate(table.columns)
            ],
            columns=["name", "type", "comment", "idx"],
        )
        dropped = [
            name
            for name, included in [
                ("type", include_type),
                ("comment", include_comment),
                ("idx", include_idx),
            ]
            if not included
        ]
        result = result.drop(columns=dropped)
        if force_column_uppercase:
            result["name"] = result["name"].str.upper()
        return result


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


class StubAnalysisError(Exception):
    """Raised as pyspark.sql.utils.AnalysisException by the pyspark stub."""


def pyspark_stub_modules() -> dict[str, ModuleType]:
    """A pyspark package with only pyspark.sql.utils.AnalysisException,
    for code that imports pyspark to catch it; pyspark is not installed
    for the tests."""
    pyspark = ModuleType("pyspark")
    sql = ModuleType("pyspark.sql")
    utils = ModuleType("pyspark.sql.utils")
    utils.__dict__["AnalysisException"] = StubAnalysisError
    sql.__dict__["utils"] = utils
    pyspark.__dict__["sql"] = sql
    return {"pyspark": pyspark, "pyspark.sql": sql, "pyspark.sql.utils": utils}


class FakeSpark:
    """A SparkSession that records the statements given to sql(). A
    statement that contains a key of failing raises StubAnalysisError
    with its value and changes no table."""

    def __init__(
        self, warehouse: Warehouse, failing: Mapping[str, str] | None = None
    ) -> None:
        self._warehouse = warehouse
        self._failing = failing or {}

    def sql(self, statement: str) -> None:
        for part, message in self._failing.items():
            if part in statement:
                self._warehouse.statements.append(("spark, failed", statement))
                raise StubAnalysisError(message)
        self._warehouse.record("spark", statement)


def check_expected_sql(name: str, generated: str) -> None:
    """Compare generated with tests/fixtures/sql/<name>.sql."""
    expected_file = EXPECTED_SQL_DIR / f"{name}.sql"
    if UPDATE_EXPECTED_SQL:
        expected_file.parent.mkdir(parents=True, exist_ok=True)
        expected_file.write_text(generated)
    assert generated == expected_file.read_text()
