import {
  EtlEngine,
  EtlType,
  ExportTool,
  ExportType,
  ImportTool,
  ImportType
} from './enums'
import {
  UITable,
  EditSetting,
  TableCreateWithoutEnum,
  Connection,
  Columns,
  UITableWithoutEnum,
  BaseAirflowDAG,
  ExportAirflowDAG,
  ImportAirflowDAG,
  AirflowTask,
  CustomAirflowDAG,
  AirflowWithDynamicKeys,
  ImportCreateAirflowDAG,
  CustomCreateAirflowDAG,
  ExportCreateAirflowDAG,
  UIExportTable,
  ExportColumns,
  UIExportTableWithoutEnum,
  ExportTableCreateWithoutEnum,
  ConfigGlobal,
  ConfigGlobalWithIndex,
  JDBCdriversWithIndex,
  JDBCdrivers,
  GenerateJDBCconnectionString,
  EncryptCredentials
} from './interfaces'
import {
  getKeyFromCustomAirflowLabel,
  getKeyFromExportAirflowLabel,
  getKeyFromExportLabel,
  getKeyFromGlobalConfigLabel,
  getKeyFromImportAirflowLabel,
  getKeyFromJDBCdriversLabel,
  // getKeyFromColumnLabel,
  // getKeyFromConnectionLabel,
  getKeyFromLabel,
  reverseMapEnumValue
} from './nameMappings'

import cloneDeep from 'lodash/cloneDeep'

// Connection

export const transformEncryptCredentialsSettings = (
  settings: EditSetting[]
): EncryptCredentials => {
  const settingsMap = settings.reduce<
    Record<string, string | number | boolean | null>
  >((acc, setting) => {
    acc[setting.label] = setting.value
    return acc
  }, {})

  return {
    connection: settingsMap['Connection'] || 'unknown',
    username: settingsMap['Username'] || 'default',
    password: settingsMap['Password'] || 'unknown'
  } as EncryptCredentials
}

export function createConnectionData(
  newConnectionSettings: EditSetting[]
): Connection {
  // Part 1: Keys that will get values from newConnectionSettings
  const part1: {
    name: string
    connection_string: string
    operator_notes: string | null
    contact_information: string | null
    description: string | null
    owner: string | null
  } = {
    name: 'unknown',
    connection_string: '',
    operator_notes: null,
    contact_information: null,
    description: null,
    owner: null
  }

  // Part 2: Default null values for all other fields in Connection
  const part2: Omit<Connection, keyof typeof part1> = {
    private_key_path: null,
    public_key_path: null,
    credentials: null,
    source: null,
    force_string: null,
    max_sessions: null,
    create_datalake_import: null,
    time_window_start: null,
    time_window_stop: null,
    time_window_timezone: null,
    seed_file: null,
    create_foreign_key: null,
    atlas_discovery: null,
    atlas_include_filter: null,
    atlas_exclude_filter: null,
    atlas_last_discovery: null,
    environment: null
  }

  const labelToKeyMap: Record<string, keyof typeof part1> = {
    Name: 'name',
    'Connection string': 'connection_string',
    'Operator notes': 'operator_notes',
    'Contact information': 'contact_information',
    Description: 'description',
    Owner: 'owner'
  }

  const filteredSettings = newConnectionSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    const value = setting.value
    const key = labelToKeyMap[setting.label]

    if (key) {
      if (typeof value === 'string' || value === null) {
        ;(part1[key] as (typeof part1)[typeof key]) = value
      }
    }
  })

  const finalConnectionData: Connection = { ...part2, ...part1 }

  return finalConnectionData
}

export function updateConnectionData(
  originalData: Connection,
  updatedSettings: EditSetting[]
): Connection {
  // Part 1: Keys that will get values from updatedSettings
  const part1: {
    connection_string: string
    private_key_path: string | null
    public_key_path: string | null
    credentials: string | null
    source: string | null
    force_string: number | null
    max_sessions: number | null
    create_datalake_import: boolean | null
    time_window_start: string | null
    time_window_stop: string | null
    time_window_timezone: string | null
    operator_notes: string | null
    contact_information: string | null
    description: string | null
    owner: string | null
    seed_file: string | null
    create_foreign_key: boolean | null
    atlas_discovery: boolean | null
    atlas_include_filter: string | null
    atlas_exclude_filter: string | null
    atlas_last_discovery: string | null
  } = {
    connection_string: originalData.connection_string,
    private_key_path: originalData.private_key_path,
    public_key_path: originalData.public_key_path,
    credentials: originalData.credentials,
    source: originalData.source,
    force_string: originalData.force_string,
    max_sessions: originalData.max_sessions,
    create_datalake_import: originalData.create_datalake_import,
    time_window_start: originalData.time_window_start,
    time_window_stop: originalData.time_window_stop,
    time_window_timezone: originalData.time_window_timezone,
    operator_notes: originalData.operator_notes,
    contact_information: originalData.contact_information,
    description: originalData.description,
    owner: originalData.owner,
    seed_file: originalData.seed_file,
    create_foreign_key: originalData.create_foreign_key,
    atlas_discovery: originalData.atlas_discovery,
    atlas_include_filter: originalData.atlas_include_filter,
    atlas_exclude_filter: originalData.atlas_exclude_filter,
    atlas_last_discovery: originalData.atlas_last_discovery
  }

  // Part 2: Keys that will retain default values
  const part2: Omit<Connection, keyof typeof part1> = {
    name: originalData.name,
    environment: originalData.environment
  }

  const labelToKeyMap: Record<string, keyof typeof part1> = {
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
    'Seed File': 'seed_file',
    'Create Foreign Key': 'create_foreign_key',
    'Atlas Discovery': 'atlas_discovery',
    'Atlas Include Filter': 'atlas_include_filter',
    'Atlas Exclude Filter': 'atlas_exclude_filter',
    'Atlas Last Discovery': 'atlas_last_discovery'
  }

  const filteredSettings = updatedSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    const value = setting.value

    // To do: use getKeyFromConnectionLabel instead of labelToKeyMap if that is better
    // const key = getKeyFromConnectionLabel(setting.label)
    const key = labelToKeyMap[setting.label]

    if (key) {
      if (
        typeof value === 'string' ||
        typeof value === 'number' ||
        typeof value === 'boolean' ||
        value === null
      ) {
        ;(part1[key] as (typeof part1)[typeof key]) = value
      }
    }
  })

  if (part1.credentials === '') {
    part1.credentials = null
  }

  // To do: make generic conversion of empty string to null, WIP:
  // Object.keys(part1).forEach((key) => {
  //   const typedKey = key as keyof typeof part1;
  //   type CanBeNull = null extends typeof part1[typeof typedKey] ? true : false;

  //   if (part1[typedKey] === ''  && (true as CanBeNull)) {
  //     part1[typedKey] = null;
  //   }
  // });

  const finalConnectionData: Connection = { ...part2, ...part1 }

  return finalConnectionData
}

// Copy connection

export function newCopyCnData(cnName: string, cnData: Connection) {
  // Creates a copy of the existing cnData to avoid mutations
  const cnDataCopy = cloneDeep(cnData)

  const updatedDagData = { ...cnDataCopy, name: cnName }
  return updatedDagData
}

// Table

// Not edited read-only fields
const fieldsToRemove = [
  'source_rowcount',
  'source_rowcount_incr',
  'target_rowcount',
  'validation_custom_query_hive_value',
  'validation_custom_query_source_value',
  'incr_minvalue',
  'incr_maxvalue',
  'incr_minvalue_pending',
  'incr_maxvalue_pending',
  'last_size',
  'last_rows',
  'last_sql_sessions',
  'last_execution',
  'generated_hive_column_definition',
  'generated_sqoop_query',
  'generated_sqoop_options',
  'generated_pk_columns',
  'copy_finished'
]

function updateColumnData(
  tableData: UITableWithoutEnum,
  setting: EditSetting,
  indexInColumns: number
) {
  if (!tableData.columns) return

  const currentColumn = tableData.columns[indexInColumns]

  const part1: {
    column_name_override: string | null
    column_type_override: string | null
    sqoop_column_type_override: string | null
    force_string: number
    include_in_import: boolean
    comment: string | null
    operator_notes: string | null
    anonymization_function: Columns['anonymization_function']
  } = {
    column_name_override: currentColumn.column_name_override,
    column_type_override: currentColumn.column_type_override,
    sqoop_column_type_override: currentColumn.sqoop_column_type_override,
    force_string: currentColumn.force_string,
    include_in_import: currentColumn.include_in_import,
    comment: currentColumn.comment,
    operator_notes: currentColumn.operator_notes,
    anonymization_function: currentColumn.anonymization_function
  }

  // Part 2: Keys that will retain default values
  const part2: Omit<Columns, keyof typeof part1> = {
    column_name: currentColumn.column_name,
    column_order: currentColumn.column_order,
    source_column_name: currentColumn.source_column_name,
    column_type: currentColumn.column_type,
    source_column_type: currentColumn.source_column_type,
    source_database_type: currentColumn.source_database_type,
    sqoop_column_type: currentColumn.sqoop_column_type,
    source_primary_key: currentColumn.source_primary_key,
    last_update_from_source: currentColumn.last_update_from_source
  }

  const labelToColumnMap: Record<string, keyof typeof part1> = {
    'Column Name Override': 'column_name_override',
    'Column Type Override': 'column_type_override',
    'Sqoop Column Type Override': 'sqoop_column_type_override',
    'Force String': 'force_string',
    'Include in Import': 'include_in_import',
    Comment: 'comment',
    'Operator notes': 'operator_notes',
    'Anonymization Function': 'anonymization_function'
  }

  const key = labelToColumnMap[setting.label]

  const settingValue = setting.value

  if (key) {
    if (
      typeof settingValue === 'string' ||
      typeof settingValue === 'number' ||
      typeof settingValue === 'boolean' ||
      settingValue === null
    ) {
      ;(part1[key] as (typeof part1)[typeof key]) = settingValue
    }
  }

  const finalColumnData: Columns = { ...part2, ...part1 }
  tableData.columns[indexInColumns] = finalColumnData
}

export function updateTableData(
  tableData: UITable,
  updatedSettings: EditSetting[],
  column?: boolean,
  indexInColumns?: number
): UITableWithoutEnum {
  const updatedTableData: UITableWithoutEnum = {
    ...tableData
  } as UITableWithoutEnum
  const filteredSettings = updatedSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    if (indexInColumns !== undefined && column === true) {
      updateColumnData(updatedTableData, setting, indexInColumns)
    } else {
      let value = setting.value as string

      if (setting.type === 'enum' && setting.enumOptions) {
        value = reverseMapEnumValue('import', setting.label, value as string)
      }

      const key = getKeyFromLabel(setting.label)

      if (key) {
        updatedTableData[key] = value
      }
    }
  })

  const finalTableData = Object.keys(updatedTableData).reduce((acc, key) => {
    if (!fieldsToRemove.includes(key)) {
      acc[key] = updatedTableData[key]
    }
    return acc
  }, {} as UITableWithoutEnum)

  return finalTableData
}

export function createTableData(
  newTableSettings: EditSetting[]
): TableCreateWithoutEnum {
  // Part 1: Keys that will get values from newTableSettings
  const part1: {
    database: string
    table: string
    connection: string
    source_schema: string
    source_table: string
    import_phase_type: string
    etl_phase_type: string
    import_tool: string
    etl_engine: string
    include_in_airflow: boolean
  } = {
    database: '',
    table: '',
    connection: '',
    source_schema: '',
    source_table: '',
    import_phase_type: ImportType.Full,
    etl_phase_type: EtlType.TruncateAndInsert,
    import_tool: ImportTool.Spark,
    etl_engine: EtlEngine.Spark,
    include_in_airflow: true
  }

  // Part 2: Keys that will retain default values
  const part2: Omit<TableCreateWithoutEnum, keyof typeof part1> = {
    last_update_from_source: null,
    sql_where_addition: null,
    nomerge_ingestion_sql_addition: null,
    airflow_priority: null,
    validate_import: null,
    validation_method: null,
    validate_source: null,
    validate_diff_allowed: null,
    validation_custom_query_source_sql: null,
    validation_custom_query_hive_sql: null,
    validation_custom_query_validate_import_table: null,
    sql_sessions: null,
    soft_delete_during_merge: null,
    incr_mode: null,
    incr_column: null,
    incr_validation_method: null,
    pk_column_override: null,
    pk_column_override_mergeonly: null,
    hive_container_size: null,
    split_count: null,
    spark_executor_memory: null,
    spark_executors: null,
    split_by_column: null,
    sqoop_custom_query: null,
    sqoop_options: null,
    sqoop_use_generated_sql: null,
    allow_text_splitter: null,
    force_string: null,
    comment: null,
    datalake_source: null,
    operator_notes: null,
    create_foreign_keys: null,
    invalidate_impala: null,
    custom_max_query: null,
    merge_compaction_method: null,
    source_table_type: null,
    import_database: null,
    import_table: null,
    history_database: null,
    history_table: null,
    columns: [] // Initialize columns explicitly as an empty array
  }

  const labelToKeyMap: Record<string, keyof typeof part1> = {
    Database: 'database',
    Table: 'table',
    Connection: 'connection',
    'Source Schema': 'source_schema',
    'Source Table': 'source_table',
    'Import Type': 'import_phase_type',
    'ETL Type': 'etl_phase_type',
    'Import Tool': 'import_tool',
    'ETL Engine': 'etl_engine',
    'Include in Airflow': 'include_in_airflow'
  }

  const filteredSettings = newTableSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    let value = setting.value

    if (setting.type === 'enum' && setting.enumOptions) {
      value = reverseMapEnumValue('import', setting.label, value as string)
    }
    const key = labelToKeyMap[setting.label]

    if (key) {
      if (typeof value === 'string' || typeof value === 'boolean') {
        ;(part1[key] as (typeof part1)[typeof key]) = value
      }
    }
  })

  const finalCreateTableData: TableCreateWithoutEnum = { ...part2, ...part1 }
  // const finalCreateTableData: Omit<TableCreateMapped, 'include_in_airflow'> = { ...part2, ...part1 };

  return finalCreateTableData
}

export function newCopyImportTableData(
  tableData: UITableWithoutEnum,
  tablePrimaryKeysSettings: EditSetting[]
): UITableWithoutEnum {
  // Creates a copy of the existing tableData to avoid mutations
  const updatedTableData: UITableWithoutEnum = cloneDeep(tableData)

  for (const setting of tablePrimaryKeysSettings) {
    if (setting.label === 'Database' && typeof setting.value === 'string') {
      updatedTableData.database = setting.value
    } else if (setting.label === 'Table' && typeof setting.value === 'string') {
      updatedTableData.table = setting.value
    }
  }

  return updatedTableData
}

/////////////////////////////////////////////////////////////////////////////////////////
// Export

function updateExportColumnData(
  tableData: UIExportTableWithoutEnum,
  setting: EditSetting,
  indexInColumns: number
) {
  if (!tableData.columns) return

  const currentColumn = tableData.columns[indexInColumns]

  const part1: {
    target_column_name: string | null
    target_column_type: string | null
    include_in_export: boolean
    operator_notes: string | null
  } = {
    target_column_name: currentColumn.target_column_name,
    target_column_type: currentColumn.target_column_type,
    include_in_export: currentColumn.include_in_export,
    operator_notes: currentColumn.operator_notes
  }

  // Part 2: Keys that will retain default values
  const part2: Omit<ExportColumns, keyof typeof part1> = {
    column_name: currentColumn.column_name,
    column_type: currentColumn.column_type,
    column_order: currentColumn.column_order,
    last_update_from_hive: currentColumn.last_update_from_hive,
    comment: currentColumn.comment
  }

  const labelToColumnMap: Record<string, keyof typeof part1> = {
    'Target Column Name': 'target_column_name',
    'Target Column Type': 'target_column_type',
    'Include in Export': 'include_in_export',
    'Operator notes': 'operator_notes'
  }

  const key = labelToColumnMap[setting.label]

  const settingValue = setting.value

  if (key) {
    if (
      typeof settingValue === 'string' ||
      typeof settingValue === 'boolean' ||
      settingValue === null
    ) {
      ;(part1[key] as (typeof part1)[typeof key]) = settingValue
    }
  }

  const finalColumnData: ExportColumns = { ...part2, ...part1 }
  tableData.columns[indexInColumns] = finalColumnData
}

export function updateExportTableData(
  tableData: UIExportTable,
  updatedSettings: EditSetting[],
  column?: boolean,
  indexInColumns?: number
): UIExportTableWithoutEnum {
  const updatedTableData: UIExportTableWithoutEnum = {
    ...tableData
  } as UIExportTableWithoutEnum
  const filteredSettings = updatedSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    if (indexInColumns !== undefined && column === true) {
      updateExportColumnData(updatedTableData, setting, indexInColumns)
    } else {
      let value = setting.value as string

      if (setting.type === 'enum' && setting.enumOptions) {
        value = reverseMapEnumValue('export', setting.label, value as string)
      }

      const key = getKeyFromExportLabel(setting.label)

      if (key) {
        updatedTableData[key] = value
      }
    }
  })

  const finalTableData = Object.keys(updatedTableData).reduce((acc, key) => {
    if (!fieldsToRemove.includes(key)) {
      acc[key] = updatedTableData[key]
    }
    return acc
  }, {} as UIExportTableWithoutEnum)

  return finalTableData
}

export function createExportTableData(
  newTableSettings: EditSetting[]
): ExportTableCreateWithoutEnum {
  // Part 1: Keys that will get values from newTableSettings
  const part1: {
    connection: string
    target_table: string
    target_schema: string
    database: string
    table: string
    export_type: string
    export_tool: string
    include_in_airflow: boolean
  } = {
    connection: '',
    target_table: '',
    target_schema: '',
    database: '',
    table: '',
    export_type: ExportType.Full,
    export_tool: ExportTool.Spark,
    include_in_airflow: true
  }

  // Part 2: Keys that will retain default values
  const part2: Omit<ExportTableCreateWithoutEnum, keyof typeof part1> = {
    last_update_from_hive: null,
    sql_where_addition: null,
    airflow_priority: null,
    force_create_temp_table: null,
    validate_export: null,
    validation_method: null,
    validation_custom_query_hive_sql: null,
    validation_custom_query_target_sql: null,
    uppercase_columns: null,
    truncate_target: null,
    sql_sessions: null,
    table_rowcount: null,
    target_rowcount: null,
    validation_custom_query_hive_value: null,
    validation_custom_query_target_value: null,
    incr_column: null,
    incr_validation_method: null,
    incr_minvalue: null,
    incr_maxvalue: null,
    incr_minvalue_pending: null,
    incr_maxvalue_pending: null,
    sqoop_options: null,
    last_size: null,
    last_rows: null,
    last_sql_sessions: null,
    last_execution: null,
    hive_container_size: null,
    create_target_table_sql: null,
    operator_notes: null,
    columns: []
  }

  const labelToKeyMap: Record<string, keyof typeof part1> = {
    Connection: 'connection',
    'Target Table': 'target_table',
    'Target Schema': 'target_schema',
    Database: 'database',
    Table: 'table',
    'Export Type': 'export_type',
    'Export Tool': 'export_tool',
    'Include in Airflow': 'include_in_airflow'
  }

  const filteredSettings = newTableSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    let value = setting.value

    if (setting.type === 'enum' && setting.enumOptions) {
      value = reverseMapEnumValue('export', setting.label, value as string)
    }
    const key = labelToKeyMap[setting.label]

    if (key) {
      if (typeof value === 'string' || typeof value === 'boolean') {
        ;(part1[key] as (typeof part1)[typeof key]) = value
      }
    }
  })

  const finalCreateTableData: ExportTableCreateWithoutEnum = {
    ...part2,
    ...part1
  }
  // const finalCreateTableData: Omit<TableCreateMapped, 'include_in_airflow'> = { ...part2, ...part1 };

  return finalCreateTableData
}

export function newCopyExportTableData(
  tableData: UIExportTableWithoutEnum,
  tablePrimaryKeysSettings: EditSetting[]
): UIExportTableWithoutEnum {
  // Creates a copy of the existing tableData to avoid mutations
  const updatedTableData: UIExportTableWithoutEnum = cloneDeep(tableData)

  for (const setting of tablePrimaryKeysSettings) {
    if (setting.label === 'Connection' && typeof setting.value === 'string') {
      updatedTableData.connection = setting.value
    } else if (
      setting.label === 'Target Table' &&
      typeof setting.value === 'string'
    ) {
      updatedTableData.target_table = setting.value
    } else if (
      setting.label === 'Target Schema' &&
      typeof setting.value === 'string'
    ) {
      updatedTableData.target_schema = setting.value
    }
  }

  return updatedTableData
}
/////////////////////////////////////////////////////////////////////////////////////////
// Airflow

function updateTasksData(
  dagData: ImportAirflowDAG | BaseAirflowDAG | ExportAirflowDAG,
  setting: EditSetting,
  indexInTasks: number
) {
  if (!dagData.tasks) return

  const currentTask = dagData.tasks[indexInTasks]

  const part1: {
    type: AirflowTask['type']
    placement: AirflowTask['placement']
    connection: string | null
    airflow_priority: number | null
    include_in_airflow: boolean
    task_dependency_downstream: string | null
    task_dependency_upstream: string | null
    task_config: string | null
    sensor_poke_interval: number | null
    sensor_connection: string | null
    sensor_soft_fail: number | null
    sudo_user: string | null
  } = {
    type: currentTask.type,
    placement: currentTask.placement,
    connection: currentTask.connection,
    airflow_priority: currentTask.airflow_priority,
    include_in_airflow: currentTask.include_in_airflow,
    task_dependency_downstream: currentTask.task_dependency_downstream,
    task_dependency_upstream: currentTask.task_dependency_upstream,
    task_config: currentTask.task_config,
    sensor_poke_interval: currentTask.sensor_poke_interval,
    sensor_connection: currentTask.sensor_connection,
    sensor_soft_fail: currentTask.sensor_soft_fail,
    sudo_user: currentTask.sudo_user
  }

  // Part 2: Readonly keys
  const part2: Omit<AirflowTask, keyof typeof part1> = {
    name: currentTask.name,
    airflow_pool: currentTask.airflow_pool,
    sensor_timeout_minutes: currentTask.sensor_timeout_minutes
  }

  const labelToColumnMap: Record<string, keyof typeof part1> = {
    Type: 'type',
    Placement: 'placement',
    Connection: 'connection',
    'Airflow Priority': 'airflow_priority',
    'Include in Airflow': 'include_in_airflow',
    'Task Dependency Downstream': 'task_dependency_downstream',
    'Task Dependency Upstream': 'task_dependency_upstream',
    'Task Config': 'task_config',
    'Sensor Poke Interval': 'sensor_poke_interval',
    'Sensor Connection': 'sensor_connection',
    'Sensor Soft Fail': 'sensor_soft_fail',
    'Sudo User': 'sudo_user'
  }

  const key = labelToColumnMap[setting.label]

  const settingValue = setting.value

  if (key) {
    if (
      typeof settingValue === 'string' ||
      typeof settingValue === 'number' ||
      typeof settingValue === 'boolean' ||
      settingValue === null
    ) {
      ;(part1[key] as (typeof part1)[typeof key]) = settingValue
    }
  }

  const finalTasksData: AirflowTask = { ...part2, ...part1 }
  dagData.tasks[indexInTasks] = finalTasksData
}

export function updateImportDagData(
  dagData: AirflowWithDynamicKeys<ImportAirflowDAG>,
  updatedSettings: EditSetting[],
  addTask?: 'create' | 'copy' | null,
  editTask?: boolean,
  indexInTasks?: number
): ImportAirflowDAG {
  const updatedDagData: AirflowWithDynamicKeys<ImportAirflowDAG> = {
    ...dagData
  }
  const filteredSettings = updatedSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  if (addTask === 'create') {
    const part1 = {
      name: '',
      type: '' as AirflowTask['type'],
      placement: '' as AirflowTask['placement'],
      connection: null,
      airflow_priority: null,
      include_in_airflow: true,
      task_dependency_downstream: null,
      task_dependency_upstream: null,
      task_config: null,
      sensor_poke_interval: null,
      sensor_connection: null,
      sensor_soft_fail: null,
      sudo_user: null
    }

    const part2: Omit<AirflowTask, keyof typeof part1> = {
      airflow_pool: null,
      sensor_timeout_minutes: null
    }

    const labelToTaskMap: Record<string, keyof typeof part1> = {
      'Task Name': 'name',
      Type: 'type',
      Placement: 'placement',
      Connection: 'connection',
      'Airflow Priority': 'airflow_priority',
      'Include in Airflow': 'include_in_airflow',
      'Task Dependency Downstream': 'task_dependency_downstream',
      'Task Dependency Upstream': 'task_dependency_upstream',
      'Task Config': 'task_config',
      'Sensor Poke Interval': 'sensor_poke_interval',
      'Sensor Connection': 'sensor_connection',
      'Sensor Soft Fail': 'sensor_soft_fail',
      'Sudo User': 'sudo_user'
    }

    filteredSettings.forEach((setting) => {
      const key = labelToTaskMap[setting.label]
      const settingValue = setting.value
      if (
        key &&
        (typeof settingValue === 'string' ||
          typeof settingValue === 'boolean' ||
          settingValue === null)
      ) {
        ;(part1[key] as (typeof part1)[typeof key]) = settingValue
      }
    })

    const finalTasksData: AirflowTask = { ...part2, ...part1 }
    updatedDagData.tasks.push(finalTasksData)
  } else if (addTask === 'copy') {
    if (
      indexInTasks === undefined ||
      !dagData.tasks ||
      !dagData.tasks[indexInTasks]
    ) {
      console.error('Invalid rowIndex or tasks array.')
      return dagData
    }

    // const taskCopy = { ...dagData.tasks[indexInTasks] }
    const taskCopy = cloneDeep(dagData.tasks[indexInTasks])

    const nameSetting = updatedSettings.find(
      (setting) => setting.label === 'Task Name'
    )
    if (nameSetting && typeof nameSetting.value === 'string') {
      taskCopy.name = nameSetting.value
    } else {
      console.error('Task Name setting is missing or invalid.')
      return dagData
    }

    updatedDagData.tasks.push(taskCopy)
  } else if (editTask && indexInTasks !== undefined) {
    filteredSettings.forEach((setting) => {
      updateTasksData(updatedDagData, setting, indexInTasks)
    })
  } else {
    filteredSettings.forEach((setting) => {
      const value = setting.value as string
      const key = getKeyFromImportAirflowLabel(setting.label)
      if (key) {
        updatedDagData[key] = value
      }
    })
  }

  const reducedDagData = Object.keys(updatedDagData).reduce((acc, key) => {
    if (!fieldsToRemove.includes(key)) {
      acc[key] = updatedDagData[key]
    }
    return acc
  }, {} as AirflowWithDynamicKeys<ImportAirflowDAG>)

  const finalDagData = reducedDagData as ImportAirflowDAG

  return finalDagData
}

/////////////////////////////////////////////////////////////////

export function updateExportDagData(
  dagData: AirflowWithDynamicKeys<ExportAirflowDAG>,
  updatedSettings: EditSetting[],
  addTask?: 'create' | 'copy' | null,
  editTask?: boolean,
  indexInTasks?: number
): ExportAirflowDAG {
  const updatedDagData: AirflowWithDynamicKeys<ExportAirflowDAG> = {
    ...dagData
  }
  const filteredSettings = updatedSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  if (addTask === 'create') {
    const part1 = {
      name: '',
      type: '' as AirflowTask['type'],
      placement: '' as AirflowTask['placement'],
      connection: null,
      airflow_priority: null,
      include_in_airflow: true,
      task_dependency_downstream: null,
      task_dependency_upstream: null,
      task_config: null,
      sensor_poke_interval: null,
      sensor_connection: null,
      sensor_soft_fail: null,
      sudo_user: null
    }

    const part2: Omit<AirflowTask, keyof typeof part1> = {
      airflow_pool: null,
      sensor_timeout_minutes: null
    }

    const labelToTaskMap: Record<string, keyof typeof part1> = {
      'Task Name': 'name',
      Type: 'type',
      Placement: 'placement',
      Connection: 'connection',
      'Airflow Priority': 'airflow_priority',
      'Include in Airflow': 'include_in_airflow',
      'Task Dependency Downstream': 'task_dependency_downstream',
      'Task Dependency Upstream': 'task_dependency_upstream',
      'Task Config': 'task_config',
      'Sensor Poke Interval': 'sensor_poke_interval',
      'Sensor Connection': 'sensor_connection',
      'Sensor Soft Fail': 'sensor_soft_fail',
      'Sudo User': 'sudo_user'
    }

    filteredSettings.forEach((setting) => {
      const key = labelToTaskMap[setting.label]
      const settingValue = setting.value
      if (
        key &&
        (typeof settingValue === 'string' ||
          typeof settingValue === 'boolean' ||
          settingValue === null)
      ) {
        ;(part1[key] as (typeof part1)[typeof key]) = settingValue
      }
    })

    const finalTasksData: AirflowTask = { ...part2, ...part1 }
    updatedDagData.tasks.push(finalTasksData)
  } else if (addTask === 'copy') {
    if (
      indexInTasks === undefined ||
      !dagData.tasks ||
      !dagData.tasks[indexInTasks]
    ) {
      console.error('Invalid rowIndex or tasks array.')
      return dagData
    }

    // const taskCopy = { ...dagData.tasks[indexInTasks] }
    const taskCopy = cloneDeep(dagData.tasks[indexInTasks])

    const nameSetting = updatedSettings.find(
      (setting) => setting.label === 'Task Name'
    )
    if (nameSetting && typeof nameSetting.value === 'string') {
      taskCopy.name = nameSetting.value
    } else {
      console.error('Task Name setting is missing or invalid.')
      return dagData
    }

    updatedDagData.tasks.push(taskCopy)
  } else if (editTask && indexInTasks !== undefined) {
    filteredSettings.forEach((setting) => {
      updateTasksData(updatedDagData, setting, indexInTasks)
    })
  } else {
    filteredSettings.forEach((setting) => {
      const value = setting.value as string
      const key = getKeyFromExportAirflowLabel(setting.label)
      if (key) {
        updatedDagData[key] = value
      }
    })
  }

  const reducedDagData = Object.keys(updatedDagData).reduce((acc, key) => {
    if (!fieldsToRemove.includes(key)) {
      acc[key] = updatedDagData[key]
    }
    return acc
  }, {} as AirflowWithDynamicKeys<ExportAirflowDAG>)

  const finalDagData = reducedDagData as ExportAirflowDAG

  return finalDagData
}

export function updateCustomDagData(
  dagData: AirflowWithDynamicKeys<CustomAirflowDAG>,
  updatedSettings: EditSetting[],
  addTask?: 'create' | 'copy' | null,
  editTask?: boolean,
  indexInTasks?: number
): CustomAirflowDAG {
  const updatedDagData: AirflowWithDynamicKeys<CustomAirflowDAG> = {
    ...dagData
  }
  const filteredSettings = updatedSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  if (addTask === 'create') {
    const part1 = {
      name: '',
      type: '' as AirflowTask['type'],
      placement: '' as AirflowTask['placement'],
      connection: null,
      airflow_priority: null,
      include_in_airflow: true,
      task_dependency_downstream: null,
      task_dependency_upstream: null,
      task_config: null,
      sensor_poke_interval: null,
      sensor_connection: null,
      sensor_soft_fail: null,
      sudo_user: null
    }

    const part2: Omit<AirflowTask, keyof typeof part1> = {
      airflow_pool: null,
      sensor_timeout_minutes: null
    }

    const labelToTaskMap: Record<string, keyof typeof part1> = {
      'Task Name': 'name',
      Type: 'type',
      Placement: 'placement',
      Connection: 'connection',
      'Airflow Priority': 'airflow_priority',
      'Include in Airflow': 'include_in_airflow',
      'Task Dependency Downstream': 'task_dependency_downstream',
      'Task Dependency Upstream': 'task_dependency_upstream',
      'Task Config': 'task_config',
      'Sensor Poke Interval': 'sensor_poke_interval',
      'Sensor Connection': 'sensor_connection',
      'Sensor Soft Fail': 'sensor_soft_fail',
      'Sudo User': 'sudo_user'
    }

    filteredSettings.forEach((setting) => {
      const key = labelToTaskMap[setting.label]
      const settingValue = setting.value
      if (
        key &&
        (typeof settingValue === 'string' ||
          typeof settingValue === 'boolean' ||
          settingValue === null)
      ) {
        ;(part1[key] as (typeof part1)[typeof key]) = settingValue
      }
    })

    const finalTasksData: AirflowTask = { ...part2, ...part1 }
    updatedDagData.tasks.push(finalTasksData)
  } else if (addTask === 'copy') {
    if (
      indexInTasks === undefined ||
      !dagData.tasks ||
      !dagData.tasks[indexInTasks]
    ) {
      console.error('Invalid rowIndex or tasks array.')
      return dagData
    }

    // const taskCopy = { ...dagData.tasks[indexInTasks] }
    const taskCopy = cloneDeep(dagData.tasks[indexInTasks])

    const nameSetting = updatedSettings.find(
      (setting) => setting.label === 'Task Name'
    )
    if (nameSetting && typeof nameSetting.value === 'string') {
      taskCopy.name = nameSetting.value
    } else {
      console.error('Task Name setting is missing or invalid.')
      return dagData
    }

    updatedDagData.tasks.push(taskCopy)
  } else if (editTask && indexInTasks !== undefined) {
    filteredSettings.forEach((setting) => {
      updateTasksData(updatedDagData, setting, indexInTasks)
    })
  } else {
    filteredSettings.forEach((setting) => {
      const value = setting.value as string
      const key = getKeyFromCustomAirflowLabel(setting.label)
      if (key) {
        updatedDagData[key] = value
      }
    })
  }

  const reducedDagData = Object.keys(updatedDagData).reduce((acc, key) => {
    if (!fieldsToRemove.includes(key)) {
      acc[key] = updatedDagData[key]
    }
    return acc
  }, {} as AirflowWithDynamicKeys<CustomAirflowDAG>)

  const finalDagData = reducedDagData as CustomAirflowDAG

  return finalDagData
}

export function createImportDagData(
  newImportAirflowData: EditSetting[]
): ImportCreateAirflowDAG {
  // Part 1: Keys that will get values from newImportAirflowData
  const part1: {
    name: string
    schedule_interval: string | null
    auto_regenerate_dag: boolean
    filter_table: string | null
  } = {
    name: '',
    schedule_interval: null,
    auto_regenerate_dag: true,
    filter_table: null
  }

  const part2: Omit<ImportCreateAirflowDAG, keyof typeof part1> = {
    retries: null,
    operator_notes: null,
    application_notes: null,
    airflow_notes: null,
    sudo_user: null,
    timezone: null,
    email: null,
    email_on_failure: null,
    email_on_retries: null,
    tags: null,
    sla_warning_time: null,
    retry_exponential_backoff: null,
    concurrency: null,
    finish_all_stage1_first: null,
    run_import_and_etl_separate: null,
    retries_stage1: null,
    retries_stage2: null,
    pool_stage1: null,
    pool_stage2: null,
    metadata_import: null,
    tasks: []
  }

  const labelToKeyMap: Record<string, keyof typeof part1> = {
    'DAG Name': 'name',
    'Schedule Interval': 'schedule_interval',
    'Auto Regenerate DAG': 'auto_regenerate_dag',
    'Filter Table': 'filter_table'
  }

  const filteredSettings = newImportAirflowData.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    const value = setting.value

    const key = labelToKeyMap[setting.label]

    if (key) {
      if (key === 'name' && typeof value === 'string') {
        part1[key] = value
      } else if (
        key === 'schedule_interval' &&
        (typeof value === 'string' || value === null)
      ) {
        part1[key] = value
      } else if (key === 'auto_regenerate_dag' && typeof value === 'boolean') {
        part1[key] = value
      } else if (
        key === 'filter_table' &&
        (typeof value === 'string' || value === null)
      ) {
        part1[key] = value
      }
    }
  })

  const finalCreateData: ImportCreateAirflowDAG = { ...part2, ...part1 }

  return finalCreateData
}

export function createExportDagData(
  newExportAirflowData: EditSetting[]
): ExportCreateAirflowDAG {
  // Part 1: Keys that will get values from newExportAirflowData
  const part1: {
    name: string
    schedule_interval: string | null
    auto_regenerate_dag: boolean
    filter_connection: string | null
    filter_target_schema: string | null
    filter_target_table: string | null
  } = {
    name: '',
    schedule_interval: null,
    auto_regenerate_dag: true,
    filter_connection: null,
    filter_target_schema: null,
    filter_target_table: null
  }

  const part2: Omit<ExportCreateAirflowDAG, keyof typeof part1> = {
    retries: null,
    operator_notes: null,
    application_notes: null,
    airflow_notes: null,
    sudo_user: null,
    timezone: null,
    email: null,
    email_on_failure: null,
    email_on_retries: null,
    tags: null,
    sla_warning_time: null,
    retry_exponential_backoff: null,
    concurrency: null,
    tasks: []
  }

  const labelToKeyMap: Record<string, keyof typeof part1> = {
    'DAG Name': 'name',
    'Schedule Interval': 'schedule_interval',
    'Auto Regenerate DAG': 'auto_regenerate_dag',
    'Filter Connection': 'filter_connection',
    'Filter Target Schema': 'filter_target_schema',
    'Filter Target Table': 'filter_target_table'
  }

  const filteredSettings = newExportAirflowData.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    const value = setting.value

    const key = labelToKeyMap[setting.label]

    if (key) {
      if (key === 'name' && typeof value === 'string') {
        part1[key] = value
      } else if (
        key === 'schedule_interval' &&
        (typeof value === 'string' || value === null)
      ) {
        part1[key] = value
      } else if (key === 'auto_regenerate_dag' && typeof value === 'boolean') {
        part1[key] = value
      } else if (
        key === 'filter_connection' &&
        (typeof value === 'string' || value === null)
      ) {
        part1[key] = value
      } else if (
        key === 'filter_target_schema' &&
        (typeof value === 'string' || value === null)
      ) {
        part1[key] = value
      } else if (
        key === 'filter_target_table' &&
        (typeof value === 'string' || value === null)
      ) {
        part1[key] = value
      }
    }
  })

  const finalCreateData: ExportCreateAirflowDAG = { ...part2, ...part1 }

  return finalCreateData
}

export function createCustomDagData(
  newCustomAirflowData: EditSetting[]
): CustomCreateAirflowDAG {
  const part1: {
    name: string
    schedule_interval: string | null
    auto_regenerate_dag: boolean
    filter_table: string | null
  } = {
    name: '',
    schedule_interval: 'None',
    auto_regenerate_dag: true,
    filter_table: null
  }

  // Part 2: Rest of the keys required by the API
  const part2: Omit<CustomCreateAirflowDAG, keyof typeof part1> = {
    retries: null,
    operator_notes: null,
    application_notes: null,
    airflow_notes: null,
    sudo_user: null,
    timezone: null,
    email: null,
    email_on_failure: null,
    email_on_retries: null,
    tags: null,
    sla_warning_time: null,
    retry_exponential_backoff: null,
    concurrency: null,
    tasks: []
  }

  const labelToKeyMap: Record<string, keyof typeof part1> = {
    'DAG Name': 'name',
    'Schedule Interval': 'schedule_interval',
    'Auto Regenerate DAG': 'auto_regenerate_dag'
  }

  const filteredSettings = newCustomAirflowData.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    const value = setting.value

    const key = labelToKeyMap[setting.label]

    if (key) {
      if (key === 'name' && typeof value === 'string') {
        part1[key] = value
      } else if (
        key === 'schedule_interval' &&
        (typeof value === 'string' || value === null)
      ) {
        part1[key] = value
      } else if (key === 'auto_regenerate_dag' && typeof value === 'boolean') {
        part1[key] = value
      }
    }
  })

  const finalCreateData: CustomCreateAirflowDAG = { ...part2, ...part1 }

  return finalCreateData
}

export function newCopyDagData(
  dagName: string,
  dagData: ImportAirflowDAG | ExportAirflowDAG | CustomAirflowDAG
): ImportCreateAirflowDAG | ExportCreateAirflowDAG | CustomCreateAirflowDAG {
  // Creates a copy of the existing dagData to avoid mutations
  const dagDataCopy = cloneDeep(dagData)

  const updatedDagData = { ...dagDataCopy, name: dagName } as
    | ImportCreateAirflowDAG
    | ExportCreateAirflowDAG
    | CustomCreateAirflowDAG

  return updatedDagData
}

// Configuration

export function updateGlobalConfigData(
  configData: ConfigGlobal,
  updatedSettings: EditSetting[]
): ConfigGlobalWithIndex {
  const updatedConfigData: ConfigGlobalWithIndex = {
    ...configData
  } as ConfigGlobalWithIndex

  const filteredSettings = updatedSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    let value = setting.value as string

    if (setting.type === 'enum' && setting.enumOptions) {
      value = reverseMapEnumValue('config', setting.label, value as string)
    }

    const key = getKeyFromGlobalConfigLabel(setting.label)

    if (key) {
      updatedConfigData[key] = value
    }
  })

  const finalConfigData = Object.keys(updatedConfigData).reduce((acc, key) => {
    if (
      filteredSettings.some(
        (setting) => getKeyFromGlobalConfigLabel(setting.label) === key
      ) &&
      !fieldsToRemove.includes(key)
    ) {
      acc[key] = updatedConfigData[key]
    }
    return acc
  }, {} as ConfigGlobalWithIndex)

  return finalConfigData
}

export function updateJDBCdriverData(
  configData: JDBCdrivers,
  updatedSettings: EditSetting[]
): JDBCdriversWithIndex {
  const updatedConfigData: JDBCdriversWithIndex = {
    ...configData
  } as JDBCdriversWithIndex

  const filteredSettings = updatedSettings.filter(
    (setting) => setting.type !== 'groupingSpace'
  )

  filteredSettings.forEach((setting) => {
    const value = setting.value as string

    const key = getKeyFromJDBCdriversLabel(setting.label)

    if (key) {
      updatedConfigData[key] = value
    }
  })

  const finalConfigData = Object.keys(updatedConfigData).reduce((acc, key) => {
    acc[key] = updatedConfigData[key]
    return acc
  }, {} as JDBCdriversWithIndex)

  return finalConfigData
}

// Bulk

// For bulkChanges with enum values
export function transformBulkChanges(
  type: 'import' | 'export',
  bulkChanges: Record<string, string | number | boolean | null>
): Record<string, string | number | boolean | null> {
  return Object.entries(bulkChanges).reduce((acc, [key, value]) => {
    try {
      const backendValue = reverseMapEnumValue(
        type,
        key,
        String(value),
        true
      )
      acc[key] = backendValue
    } catch {
      acc[key] = value
    }

    return acc
  }, {} as Record<string, string | number | boolean | null>)
}

export const transformGenerateConnectionSettings = (
  settings: EditSetting[]
): GenerateJDBCconnectionString => {
  const settingsMap = settings.reduce<
    Record<string, string | number | boolean | null>
  >((acc, setting) => {
    acc[setting.label] = setting.value
    return acc
  }, {})

  return {
    database_type: settingsMap['Database type'] || 'unknown',
    version: settingsMap['Version'] || 'default',
    hostname: settingsMap['Hostname'] || 'unknown',
    port: settingsMap['Port'] !== undefined ? settingsMap['Port'] : null,
    database: settingsMap['Database'] || 'unknown'
  } as GenerateJDBCconnectionString
}
