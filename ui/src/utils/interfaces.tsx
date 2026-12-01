import type { components } from '../api/schema'
import {
  AirflowDAGTaskPlacement,
  AirflowDAGTaskType,
  AnonymizationFunction,
  EtlEngine,
  EtlType,
  ExportIncrValidationMethod,
  ExportTool,
  ExportType,
  ExportValidationMethod,
  ImportTool,
  ImportType,
  IncrMode,
  IncrValidationMethod,
  MergeCompactionMethod,
  SettingType,
  ValidateSource,
  ValidationMethod
} from './enums'

type Schemas = components['schemas']

export interface BulkField<T> {
  key: keyof T | 'groupingspace'
  label: string
  type: string
  enumOptions?: { [key: string]: string }
  maxChar?: number
  maxInt?: number
  infoText?: string
  isRequired?: boolean
}

export type EncryptCredentials = Schemas['EncryptCredential']

export type ConnectionNames = Pick<Schemas['Connection'], 'name'>

export type Connections = Schemas['Connection']

export type ConnectionSearchFilter = Required<
  Pick<Schemas['ConnectionSearch'], 'name' | 'connection_string'>
>

export interface UiConnectionSearchFilter extends ConnectionSearchFilter {
  server_type: string | null
}

export type GenerateJDBCconnectionString =
  Schemas['GenerateJDBCConnectionString']

export type Connection = Schemas['ConnectionDetails-Output']

// Table

export type Database = Schemas['ImportDBs']

export type ImportSearchFilter = Required<
  Pick<
    Schemas['ImportTableSearch'],
    | 'connection'
    | 'database'
    | 'table'
    | 'include_in_airflow'
    | 'import_phase_type'
    | 'etl_phase_type'
    | 'import_tool'
    | 'etl_engine'
  >
>

export interface UiImportSearchFilter
  extends Omit<ImportSearchFilter, 'include_in_airflow'> {
  include_in_airflow: string | null
  last_update_from_source: string | null
}

export type ImportDiscoverSearch = Schemas['DiscoverImportTableOptions']

export interface UiImportDiscoverSearch
  extends Omit<ImportDiscoverSearch, 'connection' | 'database'> {
  connection: string | null // required in search, null for input handling
  database: string | null // required in search, null for input handling
}

export type ImportDiscoverTable = Schemas['DiscoverImportTable']

export type DbTable = Schemas['ImportTable']

export interface UiDbTable extends DbTable {
  import_phase_type_display: string
  etl_phase_type_display: string
  import_tool_display: string
  etl_engine_display: string
}

export type Table = Schemas['ImportTableDetailsRead']

type ImportTableEnumKeys =
  | 'import_phase_type'
  | 'etl_phase_type'
  | 'import_tool'
  | 'etl_engine'
  | 'validation_method'
  | 'validate_source'
  | 'incr_mode'
  | 'incr_validation_method'
  | 'merge_compaction_method'

export interface UITable extends Omit<Table, ImportTableEnumKeys> {
  import_phase_type: ImportType | null
  etl_phase_type: EtlType | null
  import_tool: ImportTool
  etl_engine: EtlEngine
  validation_method: ValidationMethod
  validate_source: ValidateSource | null
  incr_mode: IncrMode
  incr_validation_method: IncrValidationMethod | null
  merge_compaction_method: MergeCompactionMethod
}

export interface UITableWithoutEnum extends Omit<Table, ImportTableEnumKeys> {
  [key: string]: string | boolean | number | null | Columns[]
  import_phase_type: string | null
  etl_phase_type: string | null
  import_tool: string
  etl_engine: string
  validation_method: string
  validate_source: string | null
  incr_mode: string | null
  incr_validation_method: string | null
  merge_compaction_method: string
}

export type TableUpdate = ImportPKs & Schemas['ImportTableDetailsWrite']

export interface TableCreateWithoutEnum
  extends ImportPKs,
    Omit<
      Schemas['ImportTableDetailsWrite'],
      'import_phase_type' | 'etl_phase_type' | 'import_tool' | 'etl_engine'
    > {
  import_phase_type: string
  etl_phase_type: string
  import_tool: string
  etl_engine: string
}

export type TableCreate = TableUpdate

export type TableCreateMapped = {
  [K in keyof Omit<TableCreate, 'columns'>]: TableCreate[K]
} & {
  columns: Columns[]
}

export interface HeadersRowInfo {
  contentLength: string
  contentMaxReturnedRows: string
  contentRows: string
  contentTotalRows: string
}

export interface Column<T> {
  header: string
  accessor?: keyof T
  isAction?:
    | 'edit'
    | 'delete'
    | 'editAndDelete'
    | 'generateDag'
    | 'generateDagAndRename'
    | 'repair'
    | 'reset'
    | 'copy'
    | 'rename'
    | 'repairAndResetAndRenameAndCopy'
    | 'copyAndDelete'
    | 'testAndCopyAndEncryptAndDelete'
  isLink?: 'connectionLink' | 'airflow_link'
}

// Import table Columns, it is different on Export
export type Columns = Schemas['ImportTableColumnsRead']

export type EnumTypes =
  | ImportType
  | EtlType
  | ImportTool
  | EtlEngine
  | ValidationMethod
  | ValidateSource
  | IncrMode
  | IncrValidationMethod
  | MergeCompactionMethod
  | AnonymizationFunction
  | AirflowDAGTaskType
  | AirflowDAGTaskPlacement
  | ExportType
  | ExportTool

export type EditSettingValueTypes = string | number | boolean | EnumTypes

export interface EditSetting {
  label: string
  value: EditSettingValueTypes | null
  type: SettingType
  enumOptions?: {
    [key: string]: string
  }
  maxChar?: number
  maxInt?: number
  infoText?: string
  isConditionsMet?: boolean
  isHidden?: boolean
  isRequired?: boolean
}

export type ImportPKs = Schemas['ImportTablePK']

export type BulkUpdateImportTables = Schemas['ImportTableBulkUpdate']

// Export

export type ExportConnections = Schemas['ExportConnections']

export type ExportCnTable = Schemas['ExportTable']

export interface ExportCnTablesWithoutEnum
  extends Omit<ExportCnTable, 'export_type' | 'export_tool'> {
  export_type: string
  export_tool: string
}

export interface UIExportCnTables extends ExportCnTablesWithoutEnum {
  export_type_display: string
  export_tool_display: string
}

export type ExportSearchFilter = Required<
  Pick<
    Schemas['ExportTableSearch'],
    | 'connection'
    | 'target_schema'
    | 'target_table'
    | 'include_in_airflow'
    | 'export_type'
    | 'export_tool'
  >
>

export interface UiExportSearchFilter
  extends Omit<ExportSearchFilter, 'include_in_airflow'> {
  include_in_airflow: string | null
  last_update_from_hive: string | null
}

export type ExportDiscoverSearch = Schemas['DiscoverExportTableOptions']

export interface UiExportDiscoverSearch
  extends Omit<ExportDiscoverSearch, 'connection' | 'target_schema'> {
  connection: string | null // required in search, null for input handling
  target_schema: string | null // required in search, null for input handling
}

export type ExportDiscoverTable = Schemas['DiscoverExportTable']

export type ExportTable = Schemas['ExportTableDetailsRead']

export type ExportColumns = Schemas['ExportTableColumnsRead']

type ExportTableEnumKeys =
  | 'export_type'
  | 'export_tool'
  | 'validation_method'
  | 'incr_validation_method'

export interface UIExportTable extends Omit<ExportTable, ExportTableEnumKeys> {
  export_type: ExportType
  export_tool: ExportTool
  validation_method: ExportValidationMethod | null
  incr_validation_method: ExportIncrValidationMethod | null
}

export interface ExportTableCreateWithoutEnum
  extends Omit<ExportTable, ExportTableEnumKeys> {
  export_type: string
  export_tool: string
  validation_method: string | null
  incr_validation_method: string | null
}

export interface UIExportTableWithoutEnum extends ExportTableCreateWithoutEnum {
  [key: string]: string | boolean | number | null | ExportColumns[]
}

export type ExportPKs = Schemas['ExportTablePK']

export type BulkUpdateExportTables = Schemas['ExportTableBulkUpdate']

// Airflow

export interface UiAirflowsSearchFilter {
  name: string | null
  schedule_interval: string | null
  auto_regenerate_dag: string | null
}

export type BaseAirflowsData = Schemas['AirflowCustomDAGs']

export type AirflowsData = Schemas['AirflowAllDAGs']

export type AirflowsImportData = Schemas['AirflowImportDAGs']

export interface UiAirflowsImportData extends AirflowsImportData {
  auto_regenerate_dag_display: string
}

export type AirflowsExportData = Schemas['AirflowExportDAGs']

export interface UiAirflowsExportData extends AirflowsExportData {
  auto_regenerate_dag_display: string
}

export type AirflowsCustomData = BaseAirflowsData

export interface UiAirflowsCustomData extends AirflowsCustomData {
  auto_regenerate_dag_display: string
}

export type AirflowWithDynamicKeys<T> = T & {
  [key: string]: string | boolean | number | null | AirflowTask[]
}

export type BaseAirflowDAG = Schemas['AirflowCustomDAG-Output']

export type ImportAirflowDAG = Schemas['AirflowImportDAG-Output']

export type ExportAirflowDAG = Schemas['AirflowExportDAG-Output']

export type CustomAirflowDAG = BaseAirflowDAG

export type AirflowTask = Schemas['AirflowTask-Output']

export type BaseCreateAirflowDAG = Schemas['AirflowCustomDAG-Input']

export type ImportCreateAirflowDAG = Schemas['AirflowImportDAG-Input']

export type ExportCreateAirflowDAG = Schemas['AirflowExportDAG-Input']

export type CustomCreateAirflowDAG = BaseCreateAirflowDAG

export type AirflowDagPk = Schemas['AirflowDAGPK']

export type BulkUpdateAirflowDAG = Schemas['AirflowDAGBulkUpdate']

export interface UiBulkAirflowDAG extends Omit<BulkUpdateAirflowDAG, 'dags'> {
  name: string
}

// Configuration

export type ConfigGlobal = Schemas['Configuration-Output']

export interface ConfigGlobalWithIndex extends ConfigGlobal {
  [key: string]: string | boolean | number | null
}

export type JDBCdrivers = Schemas['JDBCDriver']

export interface JDBCdriversWithIndex extends JDBCdrivers {
  [key: string]: string | boolean | number | null
}

export interface ErrorDetail {
  input: string | null
  loc: string[]
  msg: string | null
  type: string | null
  url: string | null
}
export interface ErrorData {
  result?: string
  detail?: ErrorDetail[]
}
