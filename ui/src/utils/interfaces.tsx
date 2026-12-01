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
  Pick<Schemas['ConnectionSearch'], 'name' | 'connectionString'>
>

export interface UiConnectionSearchFilter extends ConnectionSearchFilter {
  serverType: string | null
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
    | 'includeInAirflow'
    | 'importPhaseType'
    | 'etlPhaseType'
    | 'importTool'
    | 'etlEngine'
  >
>

export interface UiImportSearchFilter
  extends Omit<ImportSearchFilter, 'includeInAirflow'> {
  includeInAirflow: string | null
  lastUpdateFromSource: string | null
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
  importPhaseTypeDisplay: string
  etlPhaseTypeDisplay: string
  importToolDisplay: string
  etlEngineDisplay: string
}

export type Table = Schemas['ImportTableDetailsRead']

type ImportTableEnumKeys =
  | 'importPhaseType'
  | 'etlPhaseType'
  | 'importTool'
  | 'etlEngine'
  | 'validationMethod'
  | 'validateSource'
  | 'incrMode'
  | 'incrValidationMethod'
  | 'mergeCompactionMethod'

export interface UITable extends Omit<Table, ImportTableEnumKeys> {
  importPhaseType: ImportType
  etlPhaseType: EtlType
  importTool: ImportTool
  etlEngine: EtlEngine
  validationMethod: ValidationMethod
  validateSource: ValidateSource
  incrMode: IncrMode
  incrValidationMethod: IncrValidationMethod
  mergeCompactionMethod: MergeCompactionMethod
}

export interface UITableWithoutEnum extends Omit<Table, ImportTableEnumKeys> {
  [key: string]: string | boolean | number | null | Columns[]
  importPhaseType: string
  etlPhaseType: string
  importTool: string
  etlEngine: string
  validationMethod: string
  validateSource: string
  incrMode: string | null
  incrValidationMethod: string
  mergeCompactionMethod: string
}

export type TableUpdate = ImportPKs & Schemas['ImportTableDetailsWrite']

export interface TableCreateWithoutEnum
  extends ImportPKs,
    Omit<
      Schemas['ImportTableDetailsWrite'],
      'importPhaseType' | 'etlPhaseType' | 'importTool' | 'etlEngine'
    > {
  importPhaseType: string
  etlPhaseType: string
  importTool: string
  etlEngine: string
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
  isLink?: 'connectionLink' | 'airflowLink'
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
  extends Omit<ExportCnTable, 'exportType' | 'exportTool'> {
  exportType: string
  exportTool: string
}

export interface UIExportCnTables extends ExportCnTablesWithoutEnum {
  exportTypeDisplay: string
  exportToolDisplay: string
}

export type ExportSearchFilter = Required<
  Pick<
    Schemas['ExportTableSearch'],
    | 'connection'
    | 'targetSchema'
    | 'targetTable'
    | 'includeInAirflow'
    | 'exportType'
    | 'exportTool'
  >
>

export interface UiExportSearchFilter
  extends Omit<ExportSearchFilter, 'includeInAirflow'> {
  includeInAirflow: string | null
  lastUpdateFromHive: string | null
}

export type ExportDiscoverSearch = Schemas['DiscoverExportTableOptions']

export interface UiExportDiscoverSearch
  extends Omit<ExportDiscoverSearch, 'connection' | 'targetSchema'> {
  connection: string | null // required in search, null for input handling
  targetSchema: string | null // required in search, null for input handling
}

export type ExportDiscoverTable = Schemas['DiscoverExportTable']

export type ExportTable = Schemas['ExportTableDetailsRead']

export type ExportColumns = Schemas['ExportTableColumnsRead']

type ExportTableEnumKeys =
  | 'exportType'
  | 'exportTool'
  | 'validationMethod'
  | 'incrValidationMethod'

export interface UIExportTable extends Omit<ExportTable, ExportTableEnumKeys> {
  exportType: ExportType
  exportTool: ExportTool
  validationMethod: ExportValidationMethod | null
  incrValidationMethod: ExportIncrValidationMethod | null
}

export interface ExportTableCreateWithoutEnum
  extends Omit<ExportTable, ExportTableEnumKeys> {
  exportType: string
  exportTool: string
  validationMethod: string | null
  incrValidationMethod: string | null
}

export interface UIExportTableWithoutEnum extends ExportTableCreateWithoutEnum {
  [key: string]: string | boolean | number | null | ExportColumns[]
}

export type ExportPKs = Schemas['ExportTablePK']

export type BulkUpdateExportTables = Schemas['ExportTableBulkUpdate']

// Airflow

export interface UiAirflowsSearchFilter {
  name: string | null
  scheduleInterval: string | null
  autoRegenerateDag: string | null
}

export type BaseAirflowsData = Schemas['AirflowCustomDAGs']

export type AirflowsData = Schemas['AirflowAllDAGs']

export type AirflowsImportData = Schemas['AirflowImportDAGs']

export interface UiAirflowsImportData extends AirflowsImportData {
  autoRegenerateDagDisplay: string
}

export type AirflowsExportData = Schemas['AirflowExportDAGs']

export interface UiAirflowsExportData extends AirflowsExportData {
  autoRegenerateDagDisplay: string
}

export type AirflowsCustomData = BaseAirflowsData

export interface UiAirflowsCustomData extends AirflowsCustomData {
  autoRegenerateDagDisplay: string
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
