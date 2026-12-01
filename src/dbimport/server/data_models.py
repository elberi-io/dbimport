from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict, create_model

from dbimport.config_db import config_keys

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


class Token(RestModel):
    access_token: str
    token_type: str


class TokenData(RestModel):
    username: str | None = None


class User(RestModel):
    username: str
    password: str
    disabled: bool
    fullname: str | None = None
    department: str | None = None
    email: str | None = None


class ChangeUser(RestModel):
    disabled: bool | None = None
    fullname: str | None = None
    department: str | None = None
    email: str | None = None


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
    name: str
    connection_string: str
    private_key_path: str | None = None
    public_key_path: str | None = None
    credentials: str | None = None
    source: str | None = None
    force_string: int | None = None
    max_sessions: int | None = None
    create_datalake_import: bool | None = None
    time_window_start: str | None = None
    time_window_stop: str | None = None
    time_window_timezone: str | None = None
    operator_notes: str | None = None
    contact_information: str | None = None
    description: str | None = None
    owner: str | None = None
    environment: str | None = None
    seed_file: str | None = None
    create_foreign_key: bool | None = None
    atlas_discovery: bool | None = None
    atlas_include_filter: str | None = None
    atlas_exclude_filter: str | None = None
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
    version: str
    driver: str
    classpath: str


if TYPE_CHECKING:
    # The fields are created at run time; mypy only knows the base class.
    Configuration = RestModel
else:
    Configuration = create_model(
        "Configuration",
        __base__=RestModel,
        **{
            key.name: (key.python_type | None, None)
            for key in config_keys.KEYS
            if key.rest
        },
    )


class DiscoverImportTable(RestModel):
    database: str
    table: str
    connection: str
    source_schema: str
    source_table: str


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
    anonymization_function: AnonymizationFunction


class ImportTableDetailsRead(RestModel):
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
    sql_where_addition: str | None = None
    nomerge_ingestion_sql_addition: str | None = None
    include_in_airflow: bool
    airflow_priority: int | None = None
    validate_import: bool
    validation_method: str
    validate_source: str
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
    incr_validation_method: str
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
    connection: str
    source_schema: str
    source_table: str
    import_phase_type: ImportPhaseType
    etl_phase_type: EtlPhaseType
    import_tool: ImportTool
    etl_engine: EtlEngine
    last_update_from_source: str | None = None
    sql_where_addition: str | None = None
    nomerge_ingestion_sql_addition: str | None = None
    include_in_airflow: bool | None = None
    airflow_priority: int | None = None
    validate_import: bool | None = None
    validation_method: ImportValidationMethod | None = None
    validate_source: ValidateSource | None = None
    validate_diff_allowed: int | None = None
    validation_custom_query_source_sql: str | None = None
    validation_custom_query_hive_sql: str | None = None
    validation_custom_query_validate_import_table: bool | None = None
    sql_sessions: int | None = None
    soft_delete_during_merge: bool | None = None
    incr_mode: IncrMode | None = None
    incr_column: str | None = None
    incr_validation_method: ImportIncrValidationMethod | None = None
    pk_column_override: str | None = None
    pk_column_override_mergeonly: str | None = None
    hive_container_size: int | None = None
    split_count: int | None = None
    spark_executor_memory: str | None = None
    spark_executors: int | None = None
    split_by_column: str | None = None
    sqoop_custom_query: str | None = None
    sqoop_options: str | None = None
    sqoop_use_generated_sql: bool | None = None
    allow_text_splitter: bool | None = None
    force_string: int | None = None
    comment: str | None = None
    datalake_source: str | None = None
    operator_notes: str | None = None
    copy_slave: bool | None = None
    create_foreign_keys: int | None = None
    invalidate_impala: int | None = None
    custom_max_query: str | None = None
    merge_compaction_method: MergeCompactionMethod | None = None
    source_table_type: str | None = None
    import_database: str | None = None
    import_table: str | None = None
    history_database: str | None = None
    history_table: str | None = None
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


class ImportTableBulkUpdate(RestModel):
    connection: str | None = None
    import_phase_type: ImportPhaseType | None = None
    etl_phase_type: EtlPhaseType | None = None
    import_tool: ImportTool | None = None
    etl_engine: EtlEngine | None = None
    include_in_airflow: bool | None = None
    operator_notes: str | None = None
    import_tables: list[ImportTablePK]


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
    database: str
    table: str
    connection: str
    target_schema: str
    target_table: str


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
    column_name: str
    column_type: str
    column_order: int | None = None
    target_column_name: str | None = None
    target_column_type: str | None = None
    last_update_from_hive: str | None = None
    include_in_export: bool
    comment: str | None = None
    operator_notes: str | None = None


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
    database: str
    table: str
    last_update_from_hive: str | None = None
    sql_where_addition: str | None = None
    include_in_airflow: bool | None = None
    airflow_priority: int | None = None
    force_create_temp_table: bool | None = None
    validate_export: bool | None = None
    validation_method: ExportValidationMethod | None = None
    validation_custom_query_hive_sql: str | None = None
    validation_custom_query_target_sql: str | None = None
    uppercase_columns: int | None = None
    truncate_target: bool | None = None
    sql_sessions: int | None = None
    # 	table_rowcount: int | None = None
    # 	target_rowcount: int | None = None
    # 	validation_custom_query_hive_value: str | None = None
    # 	validation_custom_query_target_value: str | None = None
    incr_column: str | None = None
    incr_validation_method: ExportIncrValidationMethod | None = None
    # 	incr_minvalue: str | None = None
    # 	incr_maxvalue: str | None = None
    # 	incr_minvalue_pending: str | None = None
    # 	incr_maxvalue_pending: str | None = None
    sqoop_options: str | None = None
    # 	last_size: int | None = None
    # 	last_rows: int | None = None
    # 	last_sql_sessions: int | None = None
    # 	last_execution: int | None = None
    hive_container_size: int | None = None
    create_target_table_sql: str | None = None
    operator_notes: str | None = None
    columns: list[ExportTableColumnsWrite] = []


class ExportTablePK(RestModel):
    connection: str
    target_schema: str
    target_table: str


class ExportTableBulkUpdate(RestModel):
    export_type: ExportType | None = None
    export_tool: ExportTool | None = None
    include_in_airflow: bool | None = None
    operator_notes: str | None = None
    export_tables: list[ExportTablePK]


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
    name: str
    type: AirflowTaskType
    placement: AirflowTaskPlacement
    connection: str | None = None
    airflow_pool: str | None = None
    airflow_priority: int | None = None
    include_in_airflow: bool
    task_dependency_downstream: str | None = None
    task_dependency_upstream: str | None = None
    task_config: str | None = None
    sensor_poke_interval: int | None = None
    sensor_timeout_minutes: int | None = None
    sensor_connection: str | None = None
    sensor_soft_fail: int | None = None
    sudo_user: str | None = None


class AirflowCustomDAG(RestModel):
    name: str
    schedule_interval: str | None = None
    retries: int | None = None
    operator_notes: str | None = None
    application_notes: str | None = None
    airflow_notes: str | None = None
    auto_regenerate_dag: bool | None = None
    sudo_user: str | None = None
    timezone: str | None = None
    email: str | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    tags: str | None = None
    sla_warning_time: str | None = None
    retry_exponential_backoff: int | None = None
    concurrency: int | None = None
    airflow_link: str | None = None
    tasks: list[AirflowTask] = []


class AirflowExportDAG(RestModel):
    name: str
    schedule_interval: str | None = None
    filter_connection: str | None = None
    filter_target_schema: str | None = None
    filter_target_table: str | None = None
    retries: int | None = None
    operator_notes: str | None = None
    application_notes: str | None = None
    auto_regenerate_dag: bool | None = None
    airflow_notes: str | None = None
    sudo_user: str | None = None
    timezone: str | None = None
    email: str | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    tags: str | None = None
    sla_warning_time: str | None = None
    retry_exponential_backoff: int | None = None
    concurrency: int | None = None
    airflow_link: str | None = None
    tasks: list[AirflowTask] = []


class AirflowImportDAG(RestModel):
    name: str
    schedule_interval: str | None = None
    filter_table: str | None = None
    finish_all_stage1_first: bool | None = None
    run_import_and_etl_separate: bool | None = None
    retries: int | None = None
    retries_stage1: int | None = None
    retries_stage2: int | None = None
    pool_stage1: str | None = None
    pool_stage2: str | None = None
    operator_notes: str | None = None
    application_notes: str | None = None
    auto_regenerate_dag: bool | None = None
    airflow_notes: str | None = None
    sudo_user: str | None = None
    metadata_import: bool | None = None
    timezone: str | None = None
    email: str | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    tags: str | None = None
    sla_warning_time: str | None = None
    retry_exponential_backoff: bool | None = None
    concurrency: int | None = None
    airflow_link: str | None = None
    tasks: list[AirflowTask] = []


class AirflowDAGPK(RestModel):
    name: str


class AirflowDAGBulkUpdate(RestModel):
    schedule_interval: str | None = None
    auto_regenerate_dag: bool | None = None
    operator_notes: str | None = None
    sudo_user: str | None = None
    timezone: str | None = None
    email: str | None = None
    email_on_failure: bool | None = None
    email_on_retries: bool | None = None
    sla_warning_time: str | None = None
    concurrency: int | None = None
    dags: list[AirflowDAGPK]
