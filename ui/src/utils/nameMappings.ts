import {
  AirflowDAGTaskPlacement,
  AirflowDAGTaskType,
  AnonymizationFunction,
  EtlEngine,
  EtlType,
  ExportTool,
  ExportType,
  ImportTool,
  ImportType,
  IncrMode,
  IncrValidationMethod,
  MergeCompactionMethod,
  RestserverAuthenticationMethod,
  ValidateSource,
  ValidationMethod
} from './enums'
import {
  AirflowWithDynamicKeys,
  Columns,
  ConfigGlobal,
  ConfigGlobalWithIndex,
  Connection,
  CustomAirflowDAG,
  ExportAirflowDAG,
  ImportAirflowDAG,
  JDBCdrivers,
  JDBCdriversWithIndex,
  UIExportTable,
  UIExportTableWithoutEnum,
  UITableWithoutEnum
} from './interfaces'

export type FilterMapping = { [key: string]: string }

export const nameDisplayMappings: { [key: string]: FilterMapping } = {
  import_phase_type: {
    [ImportType.Full]: 'Full',
    [ImportType.Incremental]: 'Incremental',
    [ImportType.OracleFlashback]: 'Oracle Flashback',
    [ImportType.MSSQLChangeTracking]: 'MSSQL Change Tracking'
  },
  etl_phase_type: {
    [EtlType.TruncateAndInsert]: 'Truncate and Insert',
    [EtlType.InsertOnly]: 'Insert only',
    [EtlType.Merge]: 'Merge',
    [EtlType.MergeHistoryAudit]: 'Merge with History Audit',
    [EtlType.External]: 'Only create external table',
    [EtlType.None]: 'None'
  },
  import_tool: {
    [ImportTool.Spark]: 'Spark',
    [ImportTool.Sqoop]: 'Sqoop'
  },
  etl_engine: {
    [EtlEngine.Hive]: 'Hive',
    [EtlEngine.Spark]: 'Spark'
  },
  validation_method: {
    [ValidationMethod.CustomQuery]: 'Custom Query',
    [ValidationMethod.RowCount]: 'Row Count'
  },
  validate_source: {
    [ValidateSource.Query]: 'Query before import',
    [ValidateSource.Sqoop]: 'Imported rows'
  },
  incr_mode: {
    [IncrMode.Append]: 'Append',
    [IncrMode.LastModified]: 'Last modified'
  },
  incr_validation_method: {
    [IncrValidationMethod.Full]: 'Full',
    [IncrValidationMethod.Incremental]: 'Incremental'
  },
  merge_compaction_method: {
    [MergeCompactionMethod.Default]: 'Default',
    [MergeCompactionMethod.None]: 'None',
    [MergeCompactionMethod.Minor]: 'Minor Compaction',
    [MergeCompactionMethod.MinorAndWait]: 'Minor Compaction and Wait',
    [MergeCompactionMethod.Major]: 'Major Compaction',
    [MergeCompactionMethod.MajorAndWait]: 'Major Compaction and Wait'
  },
  anonymization_function: {
    [AnonymizationFunction.None]: 'None',
    [AnonymizationFunction.Hash]: 'Hash',
    [AnonymizationFunction.ReplaceWithStar]: 'Replace with star',
    [AnonymizationFunction.ShowFirst4Chars]: 'Show first 4 chars'
  },

  // Export

  export_type: {
    [ExportType.Full]: 'Full',
    [ExportType.Incremental]: 'Incremental'
  },
  export_tool: {
    [ImportTool.Spark]: 'Spark',
    [ImportTool.Sqoop]: 'Sqoop'
  },
  exportValidationMethod: {
    [ValidationMethod.CustomQuery]: 'Custom Query',
    [ValidationMethod.RowCount]: 'Row Count'
  },
  exportIncrValidationMethod: {
    [IncrValidationMethod.Full]: 'Full',
    [IncrValidationMethod.Incremental]: 'Incremental'
  },

  // Airflow DAG task type:

  type: {
    [AirflowDAGTaskType.ShellScript]: 'shell script',
    [AirflowDAGTaskType.HiveSQL]: 'Hive SQL',
    [AirflowDAGTaskType.HiveSQLScript]: 'Hive SQL Script',
    [AirflowDAGTaskType.JDBCSQL]: 'JDBC SQL',
    [AirflowDAGTaskType.TriggerDAG]: 'Trigger DAG',
    [AirflowDAGTaskType.DAGSensor]: 'DAG Sensor',
    [AirflowDAGTaskType.SQLSensor]: 'SQL Sensor',
    [AirflowDAGTaskType.DBImportCommand]: 'DBImport command'
  },
  // Airflow DAG task placement:
  placement: {
    [AirflowDAGTaskPlacement.BeforeMain]: 'before main',
    [AirflowDAGTaskPlacement.AfterMain]: 'after main',
    [AirflowDAGTaskPlacement.InMain]: 'in main'
  },

  // Configuration Global

  restserver_authentication_method: {
    [RestserverAuthenticationMethod.Local]: 'local',
    [RestserverAuthenticationMethod.Pam]: 'pam'
  }
}

export const getEnumOptions = (key: string) => nameDisplayMappings[key] || {}

export const labelToUITableKey: { [label: string]: keyof UITableWithoutEnum } =
  {
    Database: 'database',
    Table: 'table',
    Connection: 'connection',
    'Source Schema': 'source_schema',
    'Source Table': 'source_table',
    'Import Type': 'import_phase_type',
    'ETL Type': 'etl_phase_type',
    'Import Tool': 'import_tool',
    'ETL Engine': 'etl_engine',
    'Last update from source': 'last_update_from_source',
    'Source Table Type': 'source_table_type',
    'Import Database': 'import_database',
    'Import Table': 'import_table',
    'History Database': 'history_database',
    'History Table': 'history_table',
    'Allow Text Splitter': 'allow_text_splitter',
    'Force String': 'force_string',
    'Split by Column': 'split_by_column',
    'Sqoop Options': 'sqoop_options',
    'SQL WHERE Addition': 'sql_where_addition',
    'Scoop Custom Query': 'sqoop_custom_query',
    'Custom Max Query': 'custom_max_query',
    'Sqoop use Generated SQL': 'sqoop_use_generated_sql',
    'No Merge Ingestion SQL Addition': 'nomerge_ingestion_sql_addition',
    'Last Size': 'last_size',
    'Last Rows': 'last_rows',
    'Last number of SQL Sessions': 'last_sql_sessions',
    'Generated Hive Column Definition': 'generated_hive_column_definition',
    'Generated Sqoop Query': 'generated_sqoop_query',
    'Generated Sqoop Options': 'generated_sqoop_options',
    'Generated Primary Key Columns': 'generated_pk_columns',
    'Incremental Min Value': 'incr_minvalue',
    'Incremental Max Value': 'incr_maxvalue',
    'Pending Min Value': 'incr_minvalue_pending',
    'Pending Max Value': 'incr_maxvalue_pending',
    'Incremental Mode': 'incr_mode',
    'Incremental Column': 'incr_column',
    'Incremental Validation Method': 'incr_validation_method',
    'Create Foreign Keys': 'create_foreign_keys',
    'Primary Key Override': 'pk_column_override',
    'Primary Key Override (Merge only)': 'pk_column_override_mergeonly',
    'Invalidate Impala': 'invalidate_impala',
    'Soft Delete during Merge': 'soft_delete_during_merge',
    'Merge Compaction Method': 'merge_compaction_method',
    'Datalake Source': 'datalake_source',
    'SQL Sessions': 'sql_sessions',
    'Hive Split Count': 'split_count',
    'Hive Tez Container size (MB)': 'hive_container_size',
    'Spark Executor Memory': 'spark_executor_memory',
    'Spark Executors': 'spark_executors',
    'Validate Import': 'validate_import',
    'Validation Method': 'validation_method',
    'Validate Source': 'validate_source',
    'Allowed Validation Difference': 'validate_diff_allowed',
    'Custom Query Source SQL': 'validation_custom_query_source_sql',
    'Custom Query Hive SQL': 'validation_custom_query_hive_sql',
    'Source Row Count': 'source_rowcount',
    'Source Row Count Incremental': 'source_rowcount_incr',
    'Target Row Count': 'target_rowcount',
    'Validate Import Table': 'validation_custom_query_validate_import_table',
    'Custom Query Source Value': 'validation_custom_query_source_value',
    'Custom Query Hive Value': 'validation_custom_query_hive_value',
    'Airflow Priority': 'airflow_priority',
    'Include in Airflow': 'include_in_airflow',
    'Operator notes': 'operator_notes',
    'Copy Finished': 'copy_finished',
    'Copy Slave': 'copy_slave'
  }

export function getKeyFromLabel(
  label: string
): keyof UITableWithoutEnum | undefined {
  return labelToUITableKey[label]
}

export const labelToUIExportTableKey: { [label: string]: keyof UIExportTable } =
  {
    Connection: 'connection',
    'Target Schema': 'target_schema',
    'Target Table': 'target_table',
    'Export Type': 'export_type',
    'Export Tool': 'export_tool',
    Database: 'database',
    Table: 'table',
    'Last update from Hive': 'last_update_from_hive',
    'SQL WHERE Addition': 'sql_where_addition',
    'Include in Airflow': 'include_in_airflow',
    'Airflow Priority': 'airflow_priority',
    'Force Create Temp Table': 'force_create_temp_table',
    'Validate Export': 'validate_export',
    'Validation Method': 'validation_method',
    'Custom Query Hive SQL': 'validation_custom_query_hive_sql',
    'Validation Custom Query Target SQL': 'validation_custom_query_target_sql',
    'Uppercase Columns': 'uppercase_columns',
    'Truncate Target': 'truncate_target',
    'SQL Sessions': 'sql_sessions',
    'Table Row Count': 'table_rowcount',
    'Target Row Count': 'target_rowcount',
    'Custom Query Hive Value': 'validation_custom_query_hive_value',
    'Validation Custom Query Target Value': 'validation_custom_query_target_value',
    'Incremental Column': 'incr_column',
    'Incremental Validation Method': 'incr_validation_method',
    'Incremental Min Value': 'incr_minvalue',
    'Incremental Max Value': 'incr_maxvalue',
    'Pending Min Value': 'incr_minvalue_pending',
    'Pending Max Value': 'incr_maxvalue_pending',
    'Sqoop Options': 'sqoop_options',
    'Last Size': 'last_size',
    'Last Rows': 'last_rows',
    'Last number of SQL Sessions': 'last_sql_sessions',
    'Last Execution': 'last_execution',
    'Hive Tez Container size (MB)': 'hive_container_size',
    'Create Target Table Sql': 'create_target_table_sql',
    'Operator notes': 'operator_notes'
  }

export function getKeyFromExportLabel(
  label: string
): keyof UIExportTableWithoutEnum | undefined {
  return labelToUIExportTableKey[label]
}

export const labelToColumnKey: { [label: string]: keyof Columns } = {
  'Column Name': 'column_name',
  'Column Order': 'column_order',
  'Source Column Name': 'source_column_name',
  'Column Type': 'column_type',
  'Source Column Type': 'source_column_type',
  'Source Database Type': 'source_database_type',
  'Column Name Override': 'column_name_override',
  'Column Type Override': 'column_type_override',
  'Sqoop Column Type': 'sqoop_column_type',
  'Sqoop Column Type Override': 'sqoop_column_type_override',
  'Force String': 'force_string',
  'Include in Import': 'include_in_import',
  'Source Primary Key': 'source_primary_key',
  'Last update from source': 'last_update_from_source',
  Comment: 'comment',
  'Operator notes': 'operator_notes',
  'Anonymization Function': 'anonymization_function'
}

export function getKeyFromColumnLabel(
  label: string
): keyof Columns | undefined {
  return labelToColumnKey[label]
}

export const labelToUIGlobalConfigKey: { [label: string]: keyof ConfigGlobal } =
  {
    'AWS Instanceids': 'airflow_aws_instanceids',
    'AWS Pool to Instanceid': 'airflow_aws_pool_to_instanceid',
    'Create Pool with Task': 'airflow_create_pool_with_task',
    'DAG Directory': 'airflow_dag_directory',
    'DAG File Group': 'airflow_dag_file_group',
    'DAG File Permission': 'airflow_dag_file_permission',
    'DAG Staging Directory': 'airflow_dag_staging_directory',
    'DBImport Command Path': 'airflow_dbimport_commandpath',
    'Default Pool Size': 'airflow_default_pool_size',
    'Dummy Task Queue': 'airflow_dummy_task_queue',
    'Major Version': 'airflow_major_version',
    'Airflow URL': 'airflow_url',
    'Sudo User': 'airflow_sudo_user',
    'Airflow Disable': 'airflow_disable',
    'Export Start Disable': 'export_start_disable',
    'Export Stage Disable': 'export_stage_disable',
    'Import Start Disable': 'import_start_disable',
    'Import Stage Disable': 'import_stage_disable',
    Timezone: 'timezone',
    'Atlas Discovery Interval': 'atlas_discovery_interval',
    'Cluster Name': 'cluster_name',
    Address: 'hdfs_address',
    'Base Directory': 'hdfs_basedir',
    Blocksize: 'hdfs_blocksize',
    'Hive Acid with Clusteredby': 'hive_acid_with_clusteredby',
    'Hive Insert Only Tables': 'hive_insert_only_tables',
    'Hive Major Compact after Merge': 'hive_major_compact_after_merge',
    'Hive Print Messages': 'hive_print_messages',
    'Hive Remove Locks by force': 'hive_remove_locks_by_force',
    'Hive Validate before execution': 'hive_validate_before_execution',
    'Hive Validate Table': 'hive_validate_table',
    'Impala Invalidate Metadata': 'impala_invalidate_metadata',
    'Import Columnname Delete': 'import_columnname_delete',
    'Import Columnname Histtime': 'import_columnname_histtime',
    'Import Columnname Import': 'import_columnname_import',
    'Import Columnname Insert': 'import_columnname_insert',
    'Import Columnname Iud': 'import_columnname_iud',
    'Import Columnname Source': 'import_columnname_source',
    'Import Columnname Update': 'import_columnname_update',
    'Import History Database': 'import_history_database',
    'Import History Table': 'import_history_table',
    'Import Process Empty': 'import_process_empty',
    'Import Staging Database': 'import_staging_database',
    'Import Staging Table': 'import_staging_table',
    'Import Work Database': 'import_work_database',
    'Import Work Table': 'import_work_table',
    'Export Staging Database': 'export_staging_database',
    'Kafka Brokers': 'kafka_brokers',
    'Kafka Saslmechanism': 'kafka_saslmechanism',
    'Kafka Securityprotocol': 'kafka_securityprotocol',
    'Kafka Topic': 'kafka_topic',
    'Kafka Trustcafile': 'kafka_trustcafile',
    'Post Airflow Dag Operations': 'post_airflow_dag_operations',
    'Post Data to AWS SNS': 'post_data_to_awssns',
    'Post Data to AWS SNS Extended': 'post_data_to_awssns_extended',
    'Post Data to AWS SNS Topic': 'post_data_to_awssns_topic',
    'Post Data to Kafka': 'post_data_to_kafka',
    'Post Data to Kafka Extended': 'post_data_to_kafka_extended',
    'Post Data to Rest': 'post_data_to_rest',
    'Post Data to Rest Extended': 'post_data_to_rest_extended',
    'Admin User': 'restserver_admin_user',
    'Authentication Method': 'restserver_authentication_method',
    'Token TTL': 'restserver_token_ttl',
    'Rest Timeout': 'rest_timeout',
    'Rest Trustcafile': 'rest_trustcafile',
    'Rest Url': 'rest_url',
    'Rest Verify SSL': 'rest_verifyssl',
    'Import Default Sessions': 'import_default_sessions',
    'Import Max Sessions': 'import_max_sessions',
    'Export Default Sessions': 'export_default_sessions',
    'Export Max Sessions': 'export_max_sessions',
    'Spark Max Executors': 'spark_max_executors',
    'Timestamp with timezone': 'timestamp_with_timezone'
  }

export function getKeyFromGlobalConfigLabel(
  label: string
): keyof ConfigGlobalWithIndex | undefined {
  return labelToUIGlobalConfigKey[label]
}

export const labelToUIJDBCdriversKey: { [label: string]: keyof JDBCdrivers } = {
  Driver: 'driver',
  'Class Path': 'classpath'
}

export function getKeyFromJDBCdriversLabel(
  label: string
): keyof JDBCdriversWithIndex | undefined {
  return labelToUIJDBCdriversKey[label]
}

export const keyNameReverseMappings: {
  [category: string]: { [key: string]: string }
} = {
  // Import
  import_phase_type: {
    Full: ImportType.Full,
    Incremental: ImportType.Incremental,
    'Oracle Flashback': ImportType.OracleFlashback,
    'MSSQL Change Tracking': ImportType.MSSQLChangeTracking
  },
  etl_phase_type: {
    'Truncate and Insert': EtlType.TruncateAndInsert,
    'Insert only': EtlType.InsertOnly,
    Merge: EtlType.Merge,
    'Merge with History Audit': EtlType.MergeHistoryAudit,
    'Only create external table': EtlType.External,
    None: EtlType.None
  },
  import_tool: {
    Spark: ImportTool.Spark,
    Sqoop: ImportTool.Sqoop
  },
  etl_engine: {
    Hive: EtlEngine.Hive,
    Spark: EtlEngine.Spark
  },
  // Export
  export_type: {
    Full: ExportType.Full,
    Incremental: ExportType.Incremental
  },
  export_tool: {
    Spark: ExportTool.Spark,
    Sqoop: ExportTool.Sqoop
  }
}

export const nameReverseMappings: {
  [category: string]: { [key: string]: string }
} = {
  'Import Type': {
    Full: ImportType.Full,
    Incremental: ImportType.Incremental,
    'Oracle Flashback': ImportType.OracleFlashback,
    'MSSQL Change Tracking': ImportType.MSSQLChangeTracking
  },
  'ETL Type': {
    'Truncate and Insert': EtlType.TruncateAndInsert,
    'Insert only': EtlType.InsertOnly,
    Merge: EtlType.Merge,
    'Merge with History Audit': EtlType.MergeHistoryAudit,
    'Only create external table': EtlType.External,
    None: EtlType.None
  },
  'Import Tool': {
    Spark: ImportTool.Spark,
    Sqoop: ImportTool.Sqoop
  },
  'ETL Engine': {
    Hive: EtlEngine.Hive,
    Spark: EtlEngine.Spark
  },
  'Validation Method': {
    'Custom Query': ValidationMethod.CustomQuery,
    'Row Count': ValidationMethod.RowCount
  },
  'Validate Source': {
    'Query before import': ValidateSource.Query,
    'Imported rows': ValidateSource.Sqoop
  },
  'Incremental Mode': {
    Append: IncrMode.Append,
    'Last Modified': IncrMode.LastModified
  },
  'Incremental Validation Method': {
    Full: IncrValidationMethod.Full,
    Incremental: IncrValidationMethod.Incremental
  },
  'Merge Compaction Method': {
    Default: MergeCompactionMethod.Default,
    None: MergeCompactionMethod.None,
    'Minor Compaction': MergeCompactionMethod.Minor,
    'Minor Compaction and Wait': MergeCompactionMethod.MinorAndWait,
    'Major Compaction': MergeCompactionMethod.Major,
    'Major Compaction and Wait': MergeCompactionMethod.MajorAndWait
  },
  'Anonymization Function': {
    None: AnonymizationFunction.None,
    Hash: AnonymizationFunction.Hash,
    'Replace with star': AnonymizationFunction.ReplaceWithStar,
    'Show first 4 chars': AnonymizationFunction.ShowFirst4Chars
  }
}

export const exportNameReverseMappings: {
  [category: string]: { [key: string]: string }
} = {
  'Export Type': {
    Full: ExportType.Full,
    Incremental: ExportType.Incremental
  },
  'Export Tool': {
    Spark: ExportTool.Spark,
    Sqoop: ExportTool.Sqoop
  },
  'Incremental Validation Method': {
    Full: IncrValidationMethod.Full,
    Incremental: IncrValidationMethod.Incremental
  },
  'Validation Method': {
    'Custom Query': ValidationMethod.CustomQuery,
    'Row Count': ValidationMethod.RowCount
  }
}

export const configNameReverseMappings: {
  [category: string]: { [key: string]: string }
} = {
  'Authentication Method': {
    local: RestserverAuthenticationMethod.Local,
    pam: RestserverAuthenticationMethod.Pam
  }
}

export function mapDisplayValue(key: string, value: string): string
export function mapDisplayValue(
  key: string,
  value: string | null
): string | null
export function mapDisplayValue(
  key: string,
  value: string | null
): string | null {
  if (value === null) {
    return null
  }
  return nameDisplayMappings[key]?.[value] || value
}

// Enum mapping

export function mapEnumValue<T extends string>(
  value: string,
  validValues: T[]
): T
export function mapEnumValue<T extends string>(
  value: string | null,
  validValues: T[]
): T | null
export function mapEnumValue<T extends string>(
  value: string | null,
  validValues: T[]
): T | null {
  if (value === null) {
    return null
  }
  if (validValues.includes(value as T)) {
    return value as T
  } else {
    throw new Error(`Invalid enum value: ${value}`)
  }
}

export function reverseMapEnumValue(
  type: 'import' | 'export' | 'config',
  category: string,
  displayValue: string,
  keyMapping?: boolean
): string
export function reverseMapEnumValue(
  type: 'import' | 'export' | 'config',
  category: string,
  displayValue: string | null,
  keyMapping?: boolean
): string | null
export function reverseMapEnumValue(
  type: 'import' | 'export' | 'config',
  category: string,
  displayValue: string | null,
  keyMapping?: boolean
): string | null {
  if (displayValue === null) {
    return null
  }
  let categoryMappings: {
    [key: string]: string
  }

  if (keyMapping === true) {
    categoryMappings = keyNameReverseMappings[category]
  } else {
    categoryMappings =
      type === 'import'
        ? nameReverseMappings[category]
        : type === 'export'
        ? exportNameReverseMappings[category]
        : configNameReverseMappings[category]
  }

  if (!categoryMappings) {
    throw new Error(`No mappings found for category: ${category}`)
  }

  const backendValue = categoryMappings[displayValue]

  if (!backendValue) {
    throw new Error(
      `No backend value found for display value: '${displayValue}' in category: '${category}'`
    )
  }
  return backendValue
}

export const labelToConnectionKey: { [label: string]: keyof Connection } = {
  Name: 'name',
  'Connection string': 'connection_string',
  'Private Key Path': 'private_key_path',
  'Public Key Path': 'public_key_path',
  Credentials: 'credentials',
  Source: 'source',
  'Force String': 'force_string',
  'Max Sessions': 'max_sessions',
  'Create Datalake Import': 'create_datalake_import',
  'Time Window Start': 'time_window_start',
  'Time Window Stop': 'time_window_stop',
  'Time Window Timezone': 'time_window_timezone',
  'Operator notes': 'operator_notes',
  'Contact information': 'contact_information',
  Description: 'description',
  Owner: 'owner',
  Environment: 'environment',
  'Seed File': 'seed_file',
  'Create Foreign Key': 'create_foreign_key',
  'Atlas Discovery': 'atlas_discovery',
  'Atlas Include Filter': 'atlas_include_filter',
  'Atlas Exclude Filter': 'atlas_exclude_filter',
  'Atlas Last Discovery': 'atlas_last_discovery'
}

export function getKeyFromConnectionLabel(
  label: string
): keyof Connection | undefined {
  return labelToConnectionKey[label]
}

// Airflow

export const labelToImportAirflowKey: {
  [label: string]: keyof ImportAirflowDAG
} = {
  'DAG Name': 'name',
  'Schedule Interval': 'schedule_interval',
  Retries: 'retries',
  'Operator notes': 'operator_notes',
  'Application Notes': 'application_notes',
  'Auto Regenerate DAG': 'auto_regenerate_dag',
  'Airflow Notes': 'airflow_notes',
  'Sudo User': 'sudo_user',
  Timezone: 'timezone',
  Email: 'email',
  'Email on Failure': 'email_on_failure',
  'Email on Retries': 'email_on_retries',
  Tags: 'tags',
  'Sla Warning Time': 'sla_warning_time',
  'Retry Exponential Backoff': 'retry_exponential_backoff',
  Concurrency: 'concurrency',

  'Filter Table': 'filter_table',
  'Finish all Import stages first': 'finish_all_stage1_first',
  'Run Import and ETL separate': 'run_import_and_etl_separate',
  'Retries Stage 1': 'retries_stage1',
  'Retries Stage 2': 'retries_stage2',
  'Pool Stage 1': 'pool_stage1',
  'Pool Stage 2': 'pool_stage2',
  'Run Only Metadata Import': 'metadata_import'
}

export const labelToExportAirflowKey: {
  [label: string]: keyof ExportAirflowDAG
} = {
  'DAG Name': 'name',
  'Schedule Interval': 'schedule_interval',
  Retries: 'retries',
  'Operator notes': 'operator_notes',
  'Application Notes': 'application_notes',
  'Auto Regenerate DAG': 'auto_regenerate_dag',
  'Airflow Notes': 'airflow_notes',
  'Sudo User': 'sudo_user',
  Timezone: 'timezone',
  Email: 'email',
  'Email on Failure': 'email_on_failure',
  'Email on Retries': 'email_on_retries',
  Tags: 'tags',
  'Sla Warning Time': 'sla_warning_time',
  'Retry Exponential Backoff': 'retry_exponential_backoff',
  Concurrency: 'concurrency',

  'Filter Connection': 'filter_connection',
  'Filter Target Schema': 'filter_target_schema',
  'Filter Target Table': 'filter_target_table'
}

export const labelToCustomAirflowKey: {
  [label: string]: keyof CustomAirflowDAG
} = {
  'DAG Name': 'name',
  'Schedule Interval': 'schedule_interval',
  Retries: 'retries',
  'Operator notes': 'operator_notes',
  'Application Notes': 'application_notes',
  'Auto Regenerate DAG': 'auto_regenerate_dag',
  'Airflow Notes': 'airflow_notes',
  'Sudo User': 'sudo_user',
  Timezone: 'timezone',
  Email: 'email',
  'Email on Failure': 'email_on_failure',
  'Email on Retries': 'email_on_retries',
  Tags: 'tags',
  'Sla Warning Time': 'sla_warning_time',
  'Retry Exponential Backoff': 'retry_exponential_backoff',
  Concurrency: 'concurrency'
}

export function getKeyFromImportAirflowLabel(
  label: string
): keyof AirflowWithDynamicKeys<ImportAirflowDAG> | undefined {
  return labelToImportAirflowKey[label]
}

export function getKeyFromExportAirflowLabel(
  label: string
): keyof AirflowWithDynamicKeys<ExportAirflowDAG> | undefined {
  return labelToExportAirflowKey[label]
}

export function getKeyFromCustomAirflowLabel(
  label: string
): keyof AirflowWithDynamicKeys<CustomAirflowDAG> | undefined {
  return labelToCustomAirflowKey[label]
}
