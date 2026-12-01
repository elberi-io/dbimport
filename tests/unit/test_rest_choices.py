from typing import Any, get_args

import pytest
from sqlalchemy import Enum

from dbimport.config_db import config_schema as schema
from dbimport.server import data_models as models


@pytest.mark.parametrize(
    ("choices", "orm_class", "attribute"),
    [
        (models.DatabaseType, schema.JDBCConnectionsDrivers, "database_type"),
        (models.ImportPhaseType, schema.ImportTables, "import_phase_type"),
        (models.EtlPhaseType, schema.ImportTables, "etl_phase_type"),
        (models.ImportTool, schema.ImportTables, "import_tool"),
        (models.EtlEngine, schema.ImportTables, "etl_engine"),
        (models.ImportValidationMethod, schema.ImportTables, "validation_method"),
        (models.ValidateSource, schema.ImportTables, "validate_source"),
        (models.IncrMode, schema.ImportTables, "incr_mode"),
        (
            models.ImportIncrValidationMethod,
            schema.ImportTables,
            "incr_validation_method",
        ),
        (
            models.MergeCompactionMethod,
            schema.ImportTables,
            "merge_compaction_method",
        ),
        (
            models.AnonymizationFunction,
            schema.ImportColumns,
            "anonymization_function",
        ),
        (models.ExportType, schema.ExportTables, "export_type"),
        (models.ExportTool, schema.ExportTables, "export_tool"),
        (models.ExportValidationMethod, schema.ExportTables, "validation_method"),
        (
            models.ExportIncrValidationMethod,
            schema.ExportTables,
            "incr_validation_method",
        ),
        (models.AirflowTaskType, schema.AirflowTasks, "task_type"),
        (models.AirflowTaskPlacement, schema.AirflowTasks, "placement"),
    ],
)
def test_rest_choices_equal_the_values_of_their_enum_column(
    choices: Any, orm_class: type[schema.Base], attribute: str
) -> None:
    column_type = orm_class.__mapper__.columns[attribute].type

    assert isinstance(column_type, Enum)
    assert get_args(choices) == tuple(column_type.enums)
