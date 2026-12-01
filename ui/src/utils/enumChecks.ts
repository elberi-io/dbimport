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
  ValidateSource,
  ValidationMethod
} from './enums'

// The request models list the allowed values; the response models keep
// strings, so stored values outside them still reach the UI.
type Schemas = components['schemas']
type ImportTable = Schemas['ImportTableDetailsWrite']
type ExportTable = Schemas['ExportTableDetailsWrite']
type ImportColumn = Schemas['ImportTableColumnsWrite']
type AirflowTask = Schemas['AirflowTask-Input']

type Equals<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false
type Assert<T extends true> = T
type Matches<Enum extends string, Field> = Equals<`${Enum}`, NonNullable<Field>>

// tsc -b fails here when an enum in enums.ts and the server schema differ.
export type EnumsMatchSchema = [
  Assert<Matches<ImportType, ImportTable['import_phase_type']>>,
  Assert<Matches<EtlType, ImportTable['etl_phase_type']>>,
  Assert<Matches<ImportTool, ImportTable['import_tool']>>,
  Assert<Matches<EtlEngine, ImportTable['etl_engine']>>,
  Assert<Matches<ValidationMethod, ImportTable['validation_method']>>,
  Assert<Matches<ValidateSource, ImportTable['validate_source']>>,
  Assert<Matches<IncrMode, ImportTable['incr_mode']>>,
  Assert<Matches<IncrValidationMethod, ImportTable['incr_validation_method']>>,
  Assert<Matches<MergeCompactionMethod, ImportTable['merge_compaction_method']>>,
  Assert<Matches<AnonymizationFunction, ImportColumn['anonymization_function']>>,
  Assert<Matches<AirflowDAGTaskType, AirflowTask['type']>>,
  Assert<Matches<AirflowDAGTaskPlacement, AirflowTask['placement']>>,
  Assert<Matches<ExportType, ExportTable['export_type']>>,
  Assert<Matches<ExportTool, ExportTable['export_tool']>>,
  Assert<Matches<ExportValidationMethod, ExportTable['validation_method']>>,
  Assert<Matches<ExportIncrValidationMethod, ExportTable['incr_validation_method']>>
]
