"""The REST write models carry the limits of the configuration database
columns they are stored in: a string longer than its column, a number
outside its column type, or a null for a NOT NULL column in a bulk update
gets 422 instead of a database error (500).
"""

from typing import Any

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, ValidationError
from sqlalchemy.dialects.mysql import TINYINT

from dbimport.config_db import config_keys
from dbimport.config_db import config_schema as schema
from dbimport.server import data_models as models
from dbimport.server import rest_server_calls as calls


def _swap(fields: dict[str, str]) -> dict[str, str]:
    return {field: column for column, field in fields.items()}


# model > (ORM class, {model field: ORM attribute})
STORED: list[tuple[type[BaseModel], type, dict[str, str]]] = [
    (models.ConnectionDetails, schema.JDBCConnections, _swap(calls.CONNECTION_FIELDS)),
    (
        models.ImportTableDetailsWrite,
        schema.ImportTables,
        _swap(calls.IMPORT_TABLE_FIELDS),
    ),
    (
        models.ImportTableColumnsWrite,
        schema.ImportColumns,
        _swap(calls.IMPORT_COLUMN_FIELDS),
    ),
    (
        models.ExportTableDetailsWrite,
        schema.ExportTables,
        _swap(calls.EXPORT_TABLE_FIELDS),
    ),
    (
        models.ExportTableColumnsWrite,
        schema.ExportColumns,
        _swap(calls.EXPORT_COLUMN_FIELDS),
    ),
    (
        models.AirflowImportDAG,
        schema.AirflowImportDAGs,
        dict(calls.AIRFLOW_IMPORT_DAG_FIELDS),
    ),
    (
        models.AirflowExportDAG,
        schema.AirflowExportDAGs,
        dict(calls.AIRFLOW_EXPORT_DAG_FIELDS),
    ),
    (
        models.AirflowCustomDAG,
        schema.AirflowCustomDAGs,
        dict(calls.AIRFLOW_CUSTOM_DAG_FIELDS),
    ),
    (
        models.AirflowTask,
        schema.AirflowTasks,
        dict(calls.AIRFLOW_TASK_FIELDS) | {"name": "task_name"},
    ),
    (models.ImportTableBulkUpdate, schema.ImportTables, dict(calls.IMPORT_TABLE_BULK)),
    (models.ExportTableBulkUpdate, schema.ExportTables, dict(calls.EXPORT_TABLE_BULK)),
    (
        models.AirflowDAGBulkUpdate,
        schema.AirflowImportDAGs,
        dict(calls.AIRFLOW_DAG_BULK),
    ),
    (
        models.AirflowDAGBulkUpdate,
        schema.AirflowExportDAGs,
        dict(calls.AIRFLOW_DAG_BULK),
    ),
    (
        models.AirflowDAGBulkUpdate,
        schema.AirflowCustomDAGs,
        dict(calls.AIRFLOW_DAG_BULK),
    ),
    (
        models.JDBCDriver,
        schema.JDBCConnectionsDrivers,
        {name: name for name in ("database_type", "version", "driver", "classpath")},
    ),
    (
        models.User,
        schema.AuthUsers,
        {name: name for name in ("username", "fullname", "department", "email")},
    ),
    (
        models.ChangeUser,
        schema.AuthUsers,
        {name: name for name in ("fullname", "department", "email")},
    ),
    (
        models.DiscoverImportTable,
        schema.ImportTables,
        {
            "database": "hive_db",
            "table": "hive_table",
            "connection": "dbalias",
            "source_schema": "source_schema",
            "source_table": "source_table",
        },
    ),
    (
        models.DiscoverExportTable,
        schema.ExportTables,
        {
            "database": "hive_db",
            "table": "hive_table",
            "connection": "dbalias",
            "target_schema": "target_schema",
            "target_table": "target_table",
        },
    ),
]
BULK = (
    models.ImportTableBulkUpdate,
    models.ExportTableBulkUpdate,
    models.AirflowDAGBulkUpdate,
)


def _column_limits(column: sa.Column[Any]) -> dict[str, int]:
    kind = column.type
    if isinstance(kind, sa.Text):
        return {"maxLength": 2**16 - 1}
    if isinstance(kind, sa.String) and kind.length:
        return {"maxLength": kind.length}
    if isinstance(kind, TINYINT):
        return {"minimum": -(2**7), "maximum": 2**7 - 1}
    if isinstance(kind, sa.SmallInteger):
        return {"minimum": -(2**15), "maximum": 2**15 - 1}
    if isinstance(kind, sa.BigInteger):
        return {"minimum": -(2**63), "maximum": 2**63 - 1}
    if isinstance(kind, sa.Integer):
        return {"minimum": -(2**31), "maximum": 2**31 - 1}
    return {}


def _branches(model: type[BaseModel], field: str) -> list[dict[str, Any]]:
    prop = model.model_json_schema(mode="validation")["properties"][field]
    branches: list[dict[str, Any]] = prop.get("anyOf", [prop])
    return branches


def _field_limits(model: type[BaseModel], field: str) -> dict[str, int]:
    for branch in _branches(model, field):
        if branch.get("type") in ("string", "integer") and "enum" not in branch:
            return {
                k: v
                for k, v in branch.items()
                if k in ("maxLength", "minimum", "maximum")
            }
    return {}


def _checked(model: type[BaseModel], field: str) -> bool:
    types = {branch.get("type") for branch in _branches(model, field)}
    enums = any(
        "enum" in branch or "const" in branch for branch in _branches(model, field)
    )
    return (
        not enums
        and bool(types & {"string", "integer"})
        and "format" not in str(_branches(model, field))
    )


CASES = [
    pytest.param(model, field, orm_class, attribute, id=f"{model.__name__}.{field}")
    for model, orm_class, fields in STORED
    for field, attribute in fields.items()
    if field in model.model_fields and _checked(model, field)
]


@pytest.mark.parametrize(
    ("model", "orm_class", "fields"),
    [
        pytest.param(*entry, id=f"{entry[0].__name__}-{entry[1].__name__}")
        for entry in STORED
    ],
)
def test_every_mapped_field_is_a_model_field_and_a_column(
    model: type[BaseModel], orm_class: type, fields: dict[str, str]
) -> None:
    columns: set[str] = set(sa.inspect(orm_class).columns.keys())

    assert set(fields) - set(model.model_fields) == set()
    assert {
        attribute for attribute in fields.values() if attribute not in columns
    } == set()


@pytest.mark.parametrize(("model", "field", "orm_class", "attribute"), CASES)
def test_write_field_has_the_limits_of_its_column(
    model: type[BaseModel], field: str, orm_class: type, attribute: str
) -> None:
    column: sa.Column[Any] = sa.inspect(orm_class).columns[attribute]

    assert _field_limits(model, field) == _column_limits(column)


@pytest.mark.parametrize(
    ("model", "field", "orm_class", "attribute"),
    [
        pytest.param(model, field, orm_class, attribute, id=f"{model.__name__}.{field}")
        for model, orm_class, fields in STORED
        if model in BULK
        for field, attribute in fields.items()
    ],
)
def test_bulk_field_refuses_null_for_a_not_null_column(
    model: type[BaseModel], field: str, orm_class: type, attribute: str
) -> None:
    column: sa.Column[Any] = sa.inspect(orm_class).columns[attribute]
    keys = next(
        name for name in model.model_fields if name.endswith(("_tables", "dags"))
    )
    try:
        model.model_validate({keys: [], field: None})
        accepts_null = True
    except ValidationError:
        accepts_null = False

    assert accepts_null == bool(column.nullable)


@pytest.mark.parametrize(
    "key",
    [
        pytest.param(key, id=key.name)
        for key in config_keys.KEYS
        if key.rest and key.kind != "bool"
    ],
)
def test_configuration_value_has_the_limits_of_its_column(
    key: config_keys.ConfigKey,
) -> None:
    attribute = "value_str" if key.kind == "str" else "value_int"
    column = sa.inspect(schema.Configuration).columns[attribute]

    assert _field_limits(models.Configuration, key.name) == _column_limits(column)
