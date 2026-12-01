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
  Assert<Matches<ImportType, ImportTable['importPhaseType']>>,
  Assert<Matches<EtlType, ImportTable['etlPhaseType']>>,
  Assert<Matches<ImportTool, ImportTable['importTool']>>,
  Assert<Matches<EtlEngine, ImportTable['etlEngine']>>,
  Assert<Matches<ValidationMethod, ImportTable['validationMethod']>>,
  Assert<Matches<ValidateSource, ImportTable['validateSource']>>,
  Assert<Matches<IncrMode, ImportTable['incrMode']>>,
  Assert<Matches<IncrValidationMethod, ImportTable['incrValidationMethod']>>,
  Assert<Matches<MergeCompactionMethod, ImportTable['mergeCompactionMethod']>>,
  Assert<Matches<AnonymizationFunction, ImportColumn['anonymizationFunction']>>,
  Assert<Matches<AirflowDAGTaskType, AirflowTask['type']>>,
  Assert<Matches<AirflowDAGTaskPlacement, AirflowTask['placement']>>,
  Assert<Matches<ExportType, ExportTable['exportType']>>,
  Assert<Matches<ExportTool, ExportTable['exportTool']>>,
  Assert<Matches<ExportValidationMethod, ExportTable['validationMethod']>>,
  Assert<Matches<ExportIncrValidationMethod, ExportTable['incrValidationMethod']>>
]
