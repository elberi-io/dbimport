from typing import TYPE_CHECKING, Annotated, Literal, Self, TypeVar

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    create_model,
    field_validator,
    model_validator,
)

from dbimport.config_db import config_keys

T = TypeVar("T")

Varchar8 = Annotated[str, Field(max_length=8)]
Varchar16 = Annotated[str, Field(max_length=16)]
Varchar32 = Annotated[str, Field(max_length=32)]
Varchar64 = Annotated[str, Field(max_length=64)]
Varchar128 = Annotated[str, Field(max_length=128)]
Varchar255 = Annotated[str, Field(max_length=255)]
Varchar256 = Annotated[str, Field(max_length=256)]
Varchar512 = Annotated[str, Field(max_length=512)]
Varchar1024 = Annotated[str, Field(max_length=1024)]
Varchar2048 = Annotated[str, Field(max_length=2048)]
Varchar16384 = Annotated[str, Field(max_length=16384)]
Text = Annotated[str, Field(max_length=2**16 - 1)]
TinyInt = Annotated[int, Field(ge=-(2**7), le=2**7 - 1)]
Int = Annotated[int, Field(ge=-(2**31), le=2**31 - 1)]
BigInt = Annotated[int, Field(ge=-(2**63), le=2**63 - 1)]

DatabaseType = Literal[
    "DB2 AS400",
    "DB2 UDB",
    "MySQL",
    "Oracle",
    "PostgreSQL",
    "Progress DB",
    "SQL Server",
    "MongoDB",
    "CacheDB",
    "Snowflake",
    "Informix",
    "SQL Anywhere",
]
ImportPhaseType = Literal["full", "incr", "oracle_flashback", "mssql_change_tracking"]
EtlPhaseType = Literal[
    "truncate_insert", "insert", "merge", "merge_history_audit", "none", "external"
]
ImportTool = Literal["spark", "sqoop"]
EtlEngine = Literal["hive", "spark"]
ImportValidationMethod = Literal["customQuery", "rowCount"]
ValidateSource = Literal["query", "sqoop"]
IncrMode = Literal["append", "lastmodified"]
ImportIncrValidationMethod = Literal["full", "incr"]
MergeCompactionMethod = Literal[
    "default", "none", "minor", "minor_and_wait", "major", "major_and_wait"
]
AnonymizationFunction = Literal[
    "None", "Hash", "Replace with star", "Show first 4 chars"
]
ExportType = Literal["full", "incr"]
ExportTool = Literal["spark", "sqoop"]
ExportValidationMethod = Literal["customQuery", "rowCount"]
ExportIncrValidationMethod = Literal["full", "incr"]
AirflowTaskType = Literal[
    "shell script",
    "Hive SQL",
    "Hive SQL Script",
    "JDBC SQL",
    "Trigger DAG",
    "DAG Sensor",
    "SQL Sensor",
    "DBImport command",
]
AirflowTaskPlacement = Literal["before main", "after main", "in main"]


class RestModel(BaseModel):
    # The server always sends fields with a default, so the response
    # schema marks them as required. Unknown fields are rejected, so a
    # client with a misspelt or old field name gets 422 instead of a save
    # that resets the field to its default (ADR-0009).
    model_config = ConfigDict(
        json_schema_serialization_defaults_required=True, extra="forbid"
    )


def _refuse_null(value: T) -> T:
    if value is None:
        raise ValueError("the column does not take null")
    return value


class BulkUpdate(RestModel):
    # A field left out keeps its value; the subclasses refuse an explicit
    # null for fields of NOT NULL columns.
    @model_validator(mode="after")
    def changes_a_field(self) -> Self:
        keys = {name for name, value in self if isinstance(value, list)}
        if not self.model_fields_set - keys:
            raise ValueError("a bulk update needs at least one field to change")
        return self


class Token(RestModel):
    access_token: str
    token_type: str


class TokenData(RestModel):
    username: str | None = None


class User(RestModel):
    username: Varchar256
    password: str
    disabled: bool
    fullname: Varchar255 | None = None
    department: Varchar255 | None = None
    email: Varchar255 | None = None


class ChangeUser(RestModel):
    disabled: bool | None = None
    fullname: Varchar255 | None = None
    department: Varchar255 | None = None
    email: Varchar255 | None = None


class ChangePassword(RestModel):
    old_password: str | None = None
    new_password: str


class Status(RestModel):
    status: str
    version: str


class ImportDBs(RestModel):
    name: str
    tables: int
    last_import: str | None = None
    last_size: int | None = None
    last_rows: int | None = None


# class testConnectionResponse(BaseModel):
# 	status: str


class ConnectionSearch(RestModel):
    name: str | None = None
    connection_string: str | None = None
    time_window_timezone: str | None = None
    operator_notes: str | None = None
    contact_information: str | None = None
    description: str | None = None
    owner: str | None = None


class Connection(RestModel):
    name: str
    connection_string: str | None = None
    server_type: str | None = None


class ConnectionDetails(RestModel):
    name: Varchar256
    connection_string: Text
    private_key_path: Varchar128 | None = None
    public_key_path: Varchar128 | None = None
    credentials: Text | None = None
    source: Varchar256 | None = None
    force_string: TinyInt | None = None
    max_sessions: TinyInt | None = None
    create_datalake_import: bool | None = None
    time_window_start: str | None = None
    time_window_stop: str | None = None
    time_window_timezone: Varchar64 | None = None
    operator_notes: Text | None = None
    contact_information: Varchar255 | None = None
    description: Varchar255 | None = None
    owner: Varchar255 | None = None
    environment: Varchar32 | None = None
    seed_file: Varchar256 | None = None
    create_foreign_key: bool | None = None
    atlas_discovery: bool | None = None
    atlas_include_filter: Varchar256 | None = None
    atlas_exclude_filter: Varchar256 | None = None
    atlas_last_discovery: str | None = None


# class encryptCredentialResult(BaseModel):
# 	result: str


class EncryptCredential(RestModel):
    connection: str
    username: str
    password: str


class GenerateJDBCConnectionString(RestModel):
    database_type: DatabaseType
    version: str
    hostname: str
    port: int | None = None
    database: str


class GeneratedJDBCConnectionString(RestModel):
    connection_string: str


class JDBCDriver(RestModel):
    database_type: DatabaseType
    version: Varchar16
    driver: Varchar128
    classpath: Varchar255


_CONFIGURATION_TYPES = {"bool": bool, "int": Int, "str": Varchar256}

if TYPE_CHECKING:
    # The fields are created at run time; mypy only knows the base class.
    Configuration = RestModel
else:
    Configuration = create_model(
        "Configuration",
        __base__=RestModel,
        **{
            key.name: (_CONFIGURATION_TYPES[key.kind] | None, None)
            for key in config_keys.KEYS
            if key.rest
        },
    )


class DiscoverImportTable(RestModel):
    database: Varchar256
    table: Varchar256
    connection: Varchar256
    source_schema: Varchar256
    source_table: Varchar256


class DiscoverImportTableOptions(RestModel):
    database: str
    connection: str
    schema_filter: str | None
    table_filter: str | None
    add_schema_to_table: bool
    add_counter_to_table: bool
    counter_start: int | None
    add_custom_text: str | None


class ImportTable(RestModel):
    database: str
    table: str
    connection: str
    source_schema: str
    source_table: str
    import_phase_type: str
    etl_phase_type: str
    import_tool: str
    etl_engine: str
    last_update_from_source: str | None = None
    include_in_airflow: bool
    operator_notes: str | None = None


class ImportTableColumnsRead(RestModel):
    # 	database: str
    # 	table: str
    column_name: str
    column_order: int
    source_column_name: str
    column_type: str
    source_column_type: str
    source_database_type: str | None = None
    column_name_override: str | None = None
    column_type_override: str | None = None
    sqoop_column_type: str | None = None
    sqoop_column_type_override: str | None = None
    force_string: int
    include_in_import: bool
    source_primary_key: int | None = None
    last_update_from_source: str
    comment: str | None = None
    operator_notes: str | None = None
    anonymization_function: str


class ImportTableColumnsWrite(RestModel):
    # 	database: str
    # 	table: str
    column_name: Varchar256
    column_order: Int
    source_column_name: Varchar256
    column_type: Varchar2048
    source_column_type: Varchar2048
    source_database_type: Varchar256 | None = None
    column_name_override: Varchar256 | None = None
    column_type_override: Varchar256 | None = None
    sqoop_column_type: Varchar256 | None = None
    sqoop_column_type_override: Varchar256 | None = None
    force_string: TinyInt
    include_in_import: bool
    source_primary_key: TinyInt | None = None
    last_update_from_source: str
    comment: Text | None = None
    operator_notes: Text | None = None
    anonymization_function: AnonymizationFunction


class ImportTableDetailsRead(RestModel):
    database: str
    table: str
    connection: str
    source_schema: str
    source_table: str
    import_phase_type: str | None = None
    etl_phase_type: str | None = None
    import_tool: str
    etl_engine: str
    last_update_from_source: str | None = None
    sql_where_addition: str | None = None
    nomerge_ingestion_sql_addition: str | None = None
    include_in_airflow: bool
    airflow_priority: int | None = None
    validate_import: bool
    validation_method: str
    validate_source: str | None = None
    validate_diff_allowed: int
    validation_custom_query_source_sql: str | None = None
    validation_custom_query_hive_sql: str | None = None
    validation_custom_query_validate_import_table: bool
    sql_sessions: int
    soft_delete_during_merge: bool
    source_rowcount: int | None = None
    source_rowcount_incr: int | None = None
    target_rowcount: int | None = None
    validation_custom_query_source_value: str | None = None
    validation_custom_query_hive_value: str | None = None
    incr_mode: str
    incr_column: str | None = None
    incr_validation_method: str | None = None
    incr_minvalue: str | None = None
    incr_maxvalue: str | None = None
    incr_minvalue_pending: str | None = None
    incr_maxvalue_pending: str | None = None
    pk_column_override: str | None = None
    pk_column_override_mergeonly: str | None = None
    hive_container_size: int | None = None
    split_count: int | None = None
    spark_executor_memory: str | None = None
    spark_executors: int | None = None
    split_by_column: str | None = None
    sqoop_custom_query: str | None = None
    sqoop_options: str | None = None
    last_size: int | None = None
    last_rows: int | None = None
    last_sql_sessions: int | None = None
    last_execution: int | None = None
    sqoop_use_generated_sql: bool
    allow_text_splitter: bool
    force_string: int
    comment: str | None = None
    generated_hive_column_definition: str | None = None
    generated_sqoop_query: str | None = None
    generated_sqoop_options: str | None = None
    generated_pk_columns: str | None = None
    datalake_source: str | None = None
    operator_notes: str | None = None
    copy_finished: str | None = None
    copy_slave: bool
    create_foreign_keys: int
    invalidate_impala: int
    custom_max_query: str | None = None
    merge_compaction_method: str
    source_table_type: str | None = None
    import_database: str | None = None
    import_table: str | None = None
    history_database: str | None = None
    history_table: str | None = None
    columns: list[ImportTableColumnsRead] = []


class ImportTableDetailsWrite(RestModel):
    # 	database: str
    # 	table: str
    connection: Varchar256
    source_schema: Varchar256
    source_table: Varchar256
    import_phase_type: ImportPhaseType
    etl_phase_type: EtlPhaseType
    import_tool: ImportTool
    etl_engine: EtlEngine
    last_update_from_source: str | None = None
    sql_where_addition: Varchar1024 | None = None
    nomerge_ingestion_sql_addition: Varchar2048 | None = None
    include_in_airflow: bool | None = None
    airflow_priority: TinyInt | None = None
    validate_import: bool | None = None
    validation_method: ImportValidationMethod | None = None
    validate_source: ValidateSource | None = None
    validate_diff_allowed: BigInt | None = None
    validation_custom_query_source_sql: Text | None = None
    validation_custom_query_hive_sql: Text | None = None
    validation_custom_query_validate_import_table: bool | None = None
    sql_sessions: TinyInt | None = None
    soft_delete_during_merge: bool | None = None
    incr_mode: IncrMode | None = None
    incr_column: Varchar256 | None = None
    incr_validation_method: ImportIncrValidationMethod | None = None
    pk_column_override: Varchar1024 | None = None
    pk_column_override_mergeonly: Varchar1024 | None = None
    hive_container_size: Int | None = None
    split_count: Int | None = None
    spark_executor_memory: Varchar8 | None = None
    spark_executors: Int | None = None
    split_by_column: Varchar64 | None = None
    sqoop_custom_query: Text | None = None
    sqoop_options: Text | None = None
    sqoop_use_generated_sql: bool | None = None
    allow_text_splitter: bool | None = None
    force_string: TinyInt | None = None
    comment: Text | None = None
    datalake_source: Varchar256 | None = None
    operator_notes: Text | None = None
    copy_slave: bool | None = None
    create_foreign_keys: TinyInt | None = None
    invalidate_impala: TinyInt | None = None
    custom_max_query: Varchar256 | None = None
    merge_compaction_method: MergeCompactionMethod | None = None
    source_table_type: Varchar16 | None = None
    import_database: Varchar256 | None = None
    import_table: Varchar256 | None = None
    history_database: Varchar256 | None = None
    history_table: Varchar256 | None = None
    columns: list[ImportTableColumnsWrite] = []


class ImportTableSearch(RestModel):
    database: str | None = None
    table: str | None = None
    connection: str | None = None
    source_schema: str | None = None
    source_table: str | None = None
    import_phase_type: str | None = None
    etl_phase_type: str | None = None
    import_tool: str | None = None
    etl_engine: str | None = None
    include_in_airflow: bool | None = None
    operator_notes: str | None = None


class ImportTablePK(RestModel):
    database: str
    table: str


class ImportTableBulkUpdate(BulkUpdate):
    connection: Varchar256 | None = None
    import_phase_type: ImportPhaseType | None = None
    etl_phase_type: EtlPhaseType | None = None
    import_tool: ImportTool | None = None
    etl_engine: EtlEngine | None = None
    include_in_airflow: bool | None = None
    operator_notes: Text | None = None
    import_tables: list[ImportTablePK]

    _not_null = field_validator(
        "connection", "import_tool", "etl_engine", "include_in_airflow"
    )(_refuse_null)


class DefaultResultResponse(RestModel):
    result: str


class ExportConnections(RestModel):
    name: str
    tables: int
    last_export: str | None = None
    last_rows: int | None = None


class ExportTableSearch(RestModel):
    connection: str | None = None
    target_schema: str | None = None
    target_table: str | None = None
    database: str | None = None
    table: str | None = None
    export_type: str | None = None
    export_tool: str | None = None
    include_in_airflow: bool | None = None
    operator_notes: str | None = None


class DiscoverExportTable(RestModel):
    database: Varchar256
    table: Varchar256
    connection: Varchar256
    target_schema: Varchar256
    target_table: Varchar256


class DiscoverExportTableOptions(RestModel):
    connection: str
    target_schema: str
    database_filter: str | None
    table_filter: str | None
    add_db_to_table: bool
    add_counter_to_table: bool
    counter_start: int | None
    add_custom_text: str | None


class ExportTable(RestModel):
    connection: str
    target_schema: str
    target_table: str
    database: str
    table: str
    export_type: str
    export_tool: str
    last_update_from_hive: str | None = None
    include_in_airflow: bool
    operator_notes: str | None = None


class ExportTableColumnsRead(RestModel):
    # 	connection: str
    # 	target_schema: str
    # 	target_table: str
    column_name: str
    column_type: str
    column_order: int | None = None
    target_column_name: str | None = None
    target_column_type: str | None = None
    last_update_from_hive: str | None = None
    include_in_export: bool
    comment: str | None = None
    operator_notes: str | None = None


class ExportTableColumnsWrite(RestModel):
    # 	connection: str
    # 	target_schema: str
    # 	target_table: str
    column_name: Varchar256
    column_type: Varchar2048
    column_order: Int | None = None
    target_column_name: Varchar256 | None = None
    target_column_type: Varchar256 | None = None
    last_update_from_hive: Annotated[str, Field(min_length=1)]
    include_in_export: bool
    comment: Text | None = None
    operator_notes: Text | None = None


class ExportTableDetailsRead(RestModel):
    connection: str
    target_schema: str
    target_table: str
    export_type: str
    export_tool: str
    database: str
    table: str
    last_update_from_hive: str | None = None
    sql_where_addition: str | None = None
    include_in_airflow: bool | None = None
    airflow_priority: int | None = None
    force_create_temp_table: bool | None = None
    validate_export: bool | None = None
    validation_method: str | None = None
    validation_custom_query_hive_sql: str | None = None
    validation_custom_query_target_sql: str | None = None
    uppercase_columns: int | None = None
    truncate_target: bool | None = None
    sql_sessions: int | None = None
    table_rowcount: int | None = None
    target_rowcount: int | None = None
    validation_custom_query_hive_value: str | None = None
    validation_custom_query_target_value: str | None = None
    incr_column: str | None = None
    incr_validation_method: str | None = None
    incr_minvalue: str | None = None
    incr_maxvalue: str | None = None
    incr_minvalue_pending: str | None = None
    incr_maxvalue_pending: str | None = None
    sqoop_options: str | None = None
    last_size: int | None = None
    last_rows: int | None = None
    last_sql_sessions: int | None = None
    last_execution: int | None = None
    hive_container_size: int | None = None
    create_target_table_sql: str | None = None
    operator_notes: str | None = None
    columns: list[ExportTableColumnsRead] = []


class ExportTableDetailsWrite(RestModel):
    # 	connection: str
    # 	target_schema: str
    # 	target_table: str
    export_type: ExportType
    export_tool: ExportTool
    database: Varchar256
    table: Varchar256
    last_update_from_hive: str | None = None
    sql_where_addition: Varchar1024 | None = None
    include_in_airflow: bool | None = None
    airflow_priority: TinyInt | None = None
    force_create_temp_table: bool | None = None
    validate_export: bool | None = None
    validation_method: ExportValidationMethod | None = None
    validation_custom_query_hive_sql: Text | None = None
    validation_custom_query_target_sql: Text | None = None
    uppercase_columns: TinyInt | None = None
    truncate_target: bool | None = None
    sql_sessions: TinyInt | None = None
    # 	table_rowcount: int | None = None
    # 	target_rowcount: int | None = None
    # 	validation_custom_query_hive_value: str | None = None
    # 	validation_custom_query_target_value: str | None = None
    incr_column: Varchar256 | None = None
    incr_validation_method: ExportIncrValidationMethod | None = None
    # 	incr_minvalue: str | None = None
    # 	incr_maxvalue: str | None = None
    # 	incr_minvalue_pending: str | None = None
    # 	incr_maxvalue_pending: str | None = None
    sqoop_options: Varchar1024 | None = None
    # 	last_size: int | None = None
    # 	last_rows: int | None = None
    # 	last_sql_sessions: int | None = None
    # 	last_execution: int | None = None
    hive_container_size: BigInt | None = None
    create_target_table_sql: Text | None = None
    operator_notes: Text | None = None
    columns: list[ExportTableColumnsWrite] = []


class ExportTablePK(RestModel):
    connection: str
    target_schema: str
    target_table: str


class ExportTableBulkUpdate(BulkUpdate):
    export_type: ExportType | None = None
    export_tool: ExportTool | None = None
    include_in_airflow: bool | None = None
    operator_notes: Text | None = None
    export_tables: list[ExportTablePK]

    _not_null = field_validator("export_type", "export_tool", "include_in_airflow")(
        _refuse_null
    )


class AirflowAllDAGs(RestModel):
    name: str
    type: str
    schedule_interval: str | None = None
    auto_regenerate_dag: bool


# 	operator_notes: str | None = None
# 	application_notes: str | None = None


class AirflowImportDAGs(RestModel):
    name: str
    filter_table: str | None = None
    schedule_interval: str | None = None
    auto_regenerate_dag: bool
    airflow_link: str | None = None
    # 	operator_notes: str | None = None
    # 	application_notes: str | None = None
    operator_notes: str | None = None
    timezone: str | None = None
    email: str | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    sla_warning_time: str | None = None
    concurrency: int | None = None


class AirflowExportDAGs(RestModel):
    name: str
    filter_connection: str | None = None
    filter_target_schema: str | None = None
    filter_target_table: str | None = None
    schedule_interval: str | None = None
    auto_regenerate_dag: bool
    airflow_link: str | None = None
    # 	operator_notes: str | None = None
    # 	application_notes: str | None = None
    operator_notes: str | None = None
    timezone: str | None = None
    email: str | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    sla_warning_time: str | None = None
    concurrency: int | None = None


class AirflowCustomDAGs(RestModel):
    name: str
    schedule_interval: str | None = None
    auto_regenerate_dag: bool
    airflow_link: str | None = None
    # 	operator_notes: str | None = None
    # 	application_notes: str | None = None
    operator_notes: str | None = None
    timezone: str | None = None
    email: str | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    sla_warning_time: str | None = None
    concurrency: int | None = None


class AirflowTask(RestModel):
    name: Varchar64
    type: AirflowTaskType
    placement: AirflowTaskPlacement
    connection: Varchar256 | None = None
    airflow_pool: Varchar64 | None = None
    airflow_priority: TinyInt | None = None
    include_in_airflow: bool
    task_dependency_downstream: Varchar256 | None = None
    task_dependency_upstream: Varchar256 | None = None
    task_config: Varchar512 | None = None
    sensor_poke_interval: Int | None = None
    sensor_timeout_minutes: Int | None = None
    sensor_connection: Varchar64 | None = None
    sensor_soft_fail: Int | None = None
    sudo_user: Varchar64 | None = None


class AirflowCustomDAG(RestModel):
    name: str
    schedule_interval: Varchar128 | None = None
    retries: Int | None = None
    operator_notes: Text | None = None
    application_notes: Text | None = None
    airflow_notes: Text | None = None
    auto_regenerate_dag: bool | None = None
    sudo_user: Varchar64 | None = None
    timezone: Varchar64 | None = None
    email: Varchar256 | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    tags: Varchar256 | None = None
    sla_warning_time: str | None = None
    retry_exponential_backoff: TinyInt | None = None
    concurrency: TinyInt | None = None
    airflow_link: str | None = None
    tasks: list[AirflowTask] = []


class AirflowExportDAG(RestModel):
    name: str
    schedule_interval: Varchar128 | None = None
    filter_connection: Varchar256 | None = None
    filter_target_schema: Varchar256 | None = None
    filter_target_table: Varchar256 | None = None
    retries: TinyInt | None = None
    operator_notes: Text | None = None
    application_notes: Text | None = None
    auto_regenerate_dag: bool | None = None
    airflow_notes: Text | None = None
    sudo_user: Varchar64 | None = None
    timezone: Varchar64 | None = None
    email: Varchar256 | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    tags: Varchar256 | None = None
    sla_warning_time: str | None = None
    retry_exponential_backoff: TinyInt | None = None
    concurrency: TinyInt | None = None
    airflow_link: str | None = None
    tasks: list[AirflowTask] = []


class AirflowImportDAG(RestModel):
    name: str
    schedule_interval: Varchar128 | None = None
    filter_table: Varchar16384 | None = None
    finish_all_stage1_first: bool | None = None
    run_import_and_etl_separate: bool | None = None
    retries: TinyInt | None = None
    retries_stage1: TinyInt | None = None
    retries_stage2: TinyInt | None = None
    pool_stage1: Varchar256 | None = None
    pool_stage2: Varchar256 | None = None
    operator_notes: Text | None = None
    application_notes: Text | None = None
    auto_regenerate_dag: bool | None = None
    airflow_notes: Text | None = None
    sudo_user: Varchar64 | None = None
    metadata_import: bool | None = None
    timezone: Varchar64 | None = None
    email: Varchar256 | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    tags: Varchar256 | None = None
    sla_warning_time: str | None = None
    retry_exponential_backoff: bool | None = None
    concurrency: TinyInt | None = None
    airflow_link: str | None = None
    tasks: list[AirflowTask] = []


class AirflowDAGPK(RestModel):
    name: str


class AirflowDAGBulkUpdate(BulkUpdate):
    schedule_interval: Varchar128 | None = None
    auto_regenerate_dag: bool | None = None
    operator_notes: Text | None = None
    sudo_user: Varchar64 | None = None
    timezone: Varchar64 | None = None
    email: Varchar256 | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    sla_warning_time: str | None = None
    concurrency: TinyInt | None = None
    dags: list[AirflowDAGPK]

    _not_null = field_validator(
        "schedule_interval",
        "auto_regenerate_dag",
        "email_on_failure",
        "email_on_retries",
    )(_refuse_null)
