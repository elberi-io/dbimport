"""Fakes for the Hive catalog, HiveServer2, Spark, the source and target
databases and subprocesses that record the SQL and commands DBImport
sends, and the check against the expected SQL files.

The expected files in tests/fixtures/sql/ are generated: to change them,
run the tests with DBIMPORT_UPDATE_EXPECTED_SQL=1 and review the diff.
"""

import copy
import json
import os
import re
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType, SimpleNamespace

import jaydebeapi
import pandas as pd
from pyhive import exc
from TCLIService.ttypes import TOperationState

from dbimport.common.exceptions import DatabaseNotFoundError

EXPECTED_SQL_DIR = Path(__file__).resolve().parent / "fixtures" / "sql"
UPDATE_EXPECTED_SQL = os.environ.get("DBIMPORT_UPDATE_EXPECTED_SQL") == "1"

_TYPE = r"(?P<type>\w+(?:\([^)]*\))?)"
_NAME = r"`?(?P<name>\w+)`?"
_DROP_TABLE = re.compile(r"drop table if exists (?:\w+\.)?`([^`]+)`\.`([^`]+)`")
_ALTER_TABLE = re.compile(
    r"alter table (?:`?\w+`?\.)?`(?P<db>[^`]+)`\.`(?P<table>[^`]+)` (?P<change>.*)",
    re.DOTALL,
)
# The CREATE of export_operations.create_export_temp_table.
_CREATE_EXPORT_TEMP_TABLE = re.compile(
    r"create table `(?P<db>[^`]+)`\.`(?P<table>[^`]+)` \((?P<columns>.*)\) "
    r"STORED AS ORC TBLPROPERTIES \('orc\.compress'='ZLIB'\)"
)
_CREATED_COLUMN = re.compile(
    rf"`(?P<name>\w+)` {_TYPE}(?: COMMENT \"(?P<comment>[^\"]*)\")?"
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
_DROP_CONSTRAINT = re.compile(r"drop constraint (?P<name>\w+)")
_ADD_PRIMARY_KEY = re.compile(
    r"add constraint (?P<name>\w+) primary key \((?P<columns>[^)]*)\) "
    r"DISABLE NOVALIDATE"
)
_ADD_FOREIGN_KEY = re.compile(
    r"add constraint (?P<name>\w+) foreign key \((?P<columns>[^)]*)\) "
    r"REFERENCES `(?P<ref_db>[^`]+)`\.`(?P<ref_table>[^`]+)` "
    r"\((?P<ref_columns>[^)]*)\) DISABLE NOVALIDATE RELY"
)
_FOREIGN_KEY_COLUMNS = [
    "fk_name",
    "source_hive_db",
    "source_hive_table",
    "ref_hive_db",
    "ref_hive_table",
    "source_column_name",
    "ref_column_name",
]


def _column_list(text: str) -> list[str]:
    return [name.strip().strip("`") for name in text.split(",")]


@dataclass
class CatalogColumn:
    name: str
    type: str
    comment: str | None = None


@dataclass
class CatalogForeignKey:
    name: str
    columns: list[str]
    ref_db: str
    ref_table: str
    ref_columns: list[str]


@dataclass
class CatalogTable:
    external: bool = False
    iceberg: bool = False
    columns: list[CatalogColumn] = field(default_factory=list)
    pk_name: str | None = None
    pk: list[str] = field(default_factory=list)
    foreign_keys: list[CatalogForeignKey] = field(default_factory=list)

    def column(self, name: str) -> CatalogColumn:
        return next(column for column in self.columns if column.name == name)


@dataclass
class Warehouse:
    """Tables of the fake catalog and the SQL sent to Hive and Spark, in
    order, each as (engine, statement).

    The CREATE of an export temp table and the column and key changes in
    the recorded SQL are applied to the tables, as the metastore would show
    them to the next read. A Hive change column without a comment keeps the
    comment the column had.
    """

    tables: dict[tuple[str, str], CatalogTable] = field(default_factory=dict)
    statements: list[tuple[str, str]] = field(default_factory=list)

    def record(self, engine: str, statement: str) -> None:
        self.statements.append((engine, statement))
        dropped = _DROP_TABLE.match(statement)
        if dropped:
            self.tables.pop((dropped.group(1), dropped.group(2)), None)
        created = _CREATE_EXPORT_TEMP_TABLE.fullmatch(statement)
        if created:
            self.tables[(created["db"], created["table"])] = CatalogTable(
                columns=[
                    CatalogColumn(column["name"], column["type"], column["comment"])
                    for column in _CREATED_COLUMN.finditer(created["columns"])
                ]
            )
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
    elif match := _DROP_CONSTRAINT.fullmatch(change):
        if table.pk_name == match["name"]:
            table.pk_name = None
            table.pk = []
        else:
            table.foreign_keys.remove(
                next(key for key in table.foreign_keys if key.name == match["name"])
            )
    elif match := _ADD_PRIMARY_KEY.fullmatch(change):
        table.pk_name = match["name"]
        table.pk = _column_list(match["columns"])
    elif match := _ADD_FOREIGN_KEY.fullmatch(change):
        table.foreign_keys.append(
            CatalogForeignKey(
                match["name"],
                _column_list(match["columns"]),
                match["ref_db"],
                match["ref_table"],
                _column_list(match["ref_columns"]),
            )
        )
    else:
        raise AssertionError(f"The fake catalog cannot apply: {change}")


class FakeCatalog:
    """The catalog methods of HiveMetastoreDirect that the code under test
    calls, answered from a Warehouse."""

    def __init__(self, warehouse: Warehouse) -> None:
        self._warehouse = warehouse

    def check_db(self, hive_db: str) -> bool:
        if not any(db == hive_db for db, _ in self._warehouse.tables):
            raise DatabaseNotFoundError(f"Can't find database '{hive_db}' in Hive")
        return True

    def check_table(self, hive_db: str, hive_table: str) -> bool:
        return (hive_db, hive_table) in self._warehouse.tables

    def is_table_transactional(self, hive_db: str, hive_table: str) -> bool:
        return False

    def is_table_view(self, hive_db: str, hive_table: str) -> bool:
        return False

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

    def get_pk(
        self, hive_db: str, hive_table: str, quoted_columns: bool = False
    ) -> str:
        """The primary key columns, comma separated; "" without a key."""
        columns = self._warehouse.tables[(hive_db, hive_table)].pk
        if quoted_columns:
            columns = [f"`{column}`" for column in columns]
        return ",".join(columns)

    def get_pk_name(self, hive_db: str, hive_table: str) -> str | None:
        return self._warehouse.tables[(hive_db, hive_table)].pk_name

    def get_fks(self, hive_db: str, hive_table: str) -> pd.DataFrame:
        """One row per foreign key, sorted by name, as HiveMetastoreDirect
        returns them."""
        keys = sorted(
            self._warehouse.tables[(hive_db, hive_table)].foreign_keys,
            key=lambda key: key.name,
        )
        return pd.DataFrame(
            [
                (
                    key.name,
                    hive_db,
                    hive_table,
                    key.ref_db,
                    key.ref_table,
                    ",".join(key.columns),
                    ",".join(key.ref_columns),
                )
                for key in keys
            ],
            columns=_FOREIGN_KEY_COLUMNS,
        )


@dataclass(frozen=True)
class Answer:
    """The one result row of a query whose text contains part."""

    part: str
    columns: tuple[str, ...]
    row: tuple[object, ...]


def _answer(answers: Sequence[Answer], query: str) -> Answer | None:
    return next((answer for answer in answers if answer.part in query), None)


_TARGET_TABLE = r"ALTER TABLE \S+ "
_TARGET_NAME = r'"?(?P<name>\w+)"?'
# The column statements of export_config.update_target_table for all
# target dialects: "add" adds a column, "change" changes the named (or
# old) column.
_TARGET_CHANGES = [
    ("add", rf"{_TARGET_TABLE}ADD (?:COLUMN )?{_TARGET_NAME} (?P<type>.+?)(?: NULL)?"),
    ("change", rf'{_TARGET_TABLE}RENAME COLUMN "?(?P<old>\w+)"? TO {_TARGET_NAME}'),
    ("change", r"EXEC sp_rename '[^']*\.(?P<old>\w+)', '(?P<name>\w+)', 'COLUMN'"),
    (
        "change",
        rf"{_TARGET_TABLE}CHANGE COLUMN (?P<old>\w+) (?P<name>\w+) (?P<type>.+?)"
        r"(?: NULL)?(?: COMMENT '(?P<comment>.*)')?",
    ),
    ("change", rf"{_TARGET_TABLE}ALTER COLUMN (?P<name>\w+) (?P<type>.+?) NULL"),
    ("change", rf"{_TARGET_TABLE}MODIFY \({_TARGET_NAME} (?P<type>.+)\)"),
    (
        "change",
        rf"{_TARGET_TABLE}ALTER COLUMN (?P<name>\w+) SET DATA TYPE (?P<type>.+)",
    ),
    ("change", rf"{_TARGET_TABLE}ALTER COLUMN {_TARGET_NAME} TYPE (?P<type>.+)"),
    (
        "change",
        rf"{_TARGET_TABLE}ALTER COLUMN {_TARGET_NAME} COMMENT '(?P<comment>.*)'",
    ),
]
# The columns of source_schema.schema_reader.read_table_columns, in its
# order.
_TABLE_DEFINITION_COLUMNS = [
    "TABLE_COMMENT",
    "SOURCE_COLUMN_NAME",
    "SOURCE_COLUMN_TYPE",
    "SOURCE_COLUMN_LENGTH",
    "SOURCE_COLUMN_COMMENT",
    "IS_NULLABLE",
    "TABLE_TYPE",
    "TABLE_CREATE_TIME",
    "DEFAULT_VALUE",
]


class FakeTarget:
    """The table of an export target database: its columns as the test sets
    them, changed by the column statements the target gets.
    A statement on a column the table does not have fails with
    jaydebeapi.DatabaseError, as on the database."""

    def __init__(self, columns: Sequence[CatalogColumn]) -> None:
        self.columns = copy.deepcopy(list(columns))

    def _column(self, name: str) -> CatalogColumn:
        for column in self.columns:
            if column.name == name:
                return column
        raise jaydebeapi.DatabaseError(f"Invalid column name '{name}'")

    def apply(self, statement: str) -> None:
        """Apply statement if it changes a column; other statements, such
        as CREATE, TRUNCATE or COMMENT ON, leave the columns as they are."""
        found = next(
            (
                (kind, match)
                for kind, pattern in _TARGET_CHANGES
                if (match := re.fullmatch(pattern, statement.strip()))
            ),
            None,
        )
        if found is None:
            if statement.lstrip().upper().startswith(("ALTER", "EXEC")):
                raise AssertionError(f"The fake target cannot apply: {statement}")
            return
        kind, match = found
        changes = match.groupdict()
        if kind == "add":
            self.columns.append(CatalogColumn(match["name"], match["type"]))
            return
        column = self._column(changes.get("old") or match["name"])
        column.name = match["name"]
        if changes.get("type") is not None:
            column.type = match["type"]
        if changes.get("comment") is not None:
            column.comment = match["comment"]

    def definition(self) -> pd.DataFrame:
        """The columns as source_schema.schema_reader.read_table_columns
        returns them."""
        return pd.DataFrame(
            [
                (None, column.name, column.type, None, column.comment)
                + ("YES", "TABLE", None, None)
                for column in self.columns
            ],
            columns=_TABLE_DEFINITION_COLUMNS,
        )


class FakeJdbcCursor:
    """A jaydebeapi cursor of the source or target database. Each statement
    is recorded and answered by the first answer whose part it contains; a
    statement without an answer fails the test. With a target, statements
    that change its columns are applied to it, and statements other than
    SELECT need no answer: they have no result set, as DDL on the
    database."""

    def __init__(
        self,
        warehouse: Warehouse,
        answers: Sequence[Answer],
        target: FakeTarget | None = None,
    ) -> None:
        self._warehouse = warehouse
        self._answers = answers
        self._target = target
        self._result: Answer | None = None

    def execute(self, query: str) -> None:
        self._warehouse.record("jdbc", query)
        if self._target is not None:
            self._target.apply(query)
        self._result = _answer(self._answers, query)
        no_result_set = (
            self._target is not None and not query.lstrip().lower().startswith("select")
        )
        if self._result is None and not no_result_set:
            raise AssertionError(f"The fake database cannot answer: {query}")

    def _row(self) -> Answer:
        if self._result is None:
            raise jaydebeapi.Error("No result set")
        return self._result

    @property
    def description(self) -> list[tuple[str]]:
        return [(column,) for column in self._row().columns]

    def fetchone(self) -> tuple[object, ...]:
        return self._row().row

    def fetchall(self) -> list[tuple[object, ...]]:
        return [self._row().row]


class FakeHiveCursor:
    """A PyHive cursor whose statements finish at once. A statement that
    contains the part of an answer returns its row; any other has no
    result set, as DDL and DML on HiveServer2."""

    def __init__(self, warehouse: Warehouse, answers: Sequence[Answer] = ()) -> None:
        self._warehouse = warehouse
        self._answers = answers
        self._result: Answer | None = None

    def execute(self, operation: str, async_: bool = False) -> None:
        self._warehouse.record("hive", operation)
        self._result = _answer(self._answers, operation)

    @property
    def description(self) -> list[tuple[str]]:
        assert self._result is not None
        return [(column,) for column in self._result.columns]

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
        if self._result is None:
            raise exc.ProgrammingError("No result set")
        return [self._result.row]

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


def _literal(value: object) -> str:
    return json.dumps(value) if isinstance(value, str) else repr(value)


class _CallChain:
    """Records a builder chain such as read.format(...).option(...) and
    writes it to the warehouse when its last call comes."""

    def __init__(self, warehouse: Warehouse, engine: str) -> None:
        self._warehouse = warehouse
        self._engine = engine
        self._calls: list[str] = []

    def _add(self, name: str, *args: object) -> None:
        self._calls.append(f"{name}({', '.join(_literal(arg) for arg in args)})")

    def _record(self) -> None:
        self._warehouse.record(self._engine, "\n  .".join(self._calls))


class FakeDataFrameReader(_CallChain):
    """spark.read; the value of the password option is not recorded."""

    def __init__(self, warehouse: Warehouse) -> None:
        super().__init__(warehouse, "spark read")

    def format(self, source: str) -> "FakeDataFrameReader":
        self._add("format", source)
        return self

    def option(self, key: str, value: object) -> "FakeDataFrameReader":
        self._add("option", key, "<password>" if key == "password" else value)
        return self

    def load(self, *paths: str) -> "FakeDataFrame":
        self._add("load", *paths)
        self._record()
        return FakeDataFrame(self._warehouse)


class FakeDataFrameWriter(_CallChain):
    def __init__(self, warehouse: Warehouse) -> None:
        super().__init__(warehouse, "spark write")

    def mode(self, save_mode: str) -> "FakeDataFrameWriter":
        self._add("mode", save_mode)
        return self

    def format(self, source: str) -> "FakeDataFrameWriter":
        self._add("format", source)
        return self

    def save(self, path: str) -> None:
        self._add("save", path)
        self._record()


class FakeDataFrame:
    """A DataFrame of ROWS rows; every aggregate of it is AGGREGATE."""

    ROWS = 3
    AGGREGATE = 42

    def __init__(self, warehouse: Warehouse) -> None:
        self._warehouse = warehouse

    @property
    def write(self) -> FakeDataFrameWriter:
        return FakeDataFrameWriter(self._warehouse)

    def count(self) -> int:
        return self.ROWS

    def groupBy(self, *columns: str) -> "FakeDataFrame":  # noqa: N802 - the name in pyspark
        return self

    def max(self, *columns: str) -> "FakeDataFrame":
        return self

    def first(self) -> tuple[int]:
        return (self.AGGREGATE,)


class FakeProcess:
    """A process that has finished without output and with exit code 0."""

    stdout = SimpleNamespace(readline=lambda: b"", readlines=lambda: [])

    def poll(self) -> int:
        return 0

    def communicate(self) -> tuple[bytes, bytes]:
        return b"", b""


class FakeSubprocess:
    """The subprocess module for code that starts sqoop and hdfs: Popen
    records the command, one argument per line."""

    PIPE = subprocess.PIPE
    STDOUT = subprocess.STDOUT

    def __init__(self, warehouse: Warehouse) -> None:
        self._warehouse = warehouse

    def Popen(self, args: Sequence[str], **kwargs: object) -> FakeProcess:  # noqa: N802 - the name of subprocess.Popen
        self._warehouse.record("subprocess", json.dumps(list(args), indent=2))
        return FakeProcess()


class FakeSpark:
    """A SparkSession that records the statements given to sql() and the
    reads and writes of its DataFrames. A statement that contains a key
    of failing raises StubAnalysisError with its value and changes no
    table."""

    def __init__(
        self, warehouse: Warehouse, failing: Mapping[str, str] | None = None
    ) -> None:
        self._warehouse = warehouse
        self._failing = failing or {}

    @property
    def read(self) -> FakeDataFrameReader:
        return FakeDataFrameReader(self._warehouse)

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
