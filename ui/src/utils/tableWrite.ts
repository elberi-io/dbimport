import type { components } from '../api/schema'

type Schemas = components['schemas']
type ReadOnly<Read, Write> = Record<Exclude<keyof Read, keyof Write>, true>

// The server sends these fields but rejects them in a save (422). tsc fails
// here when the schema gains or loses a read-only field.
const importTableReadOnly: ReadOnly<
  Schemas['ImportTableDetailsRead'],
  Schemas['ImportTableDetailsWrite']
> = {
  database: true,
  table: true,
  source_rowcount: true,
  source_rowcount_incr: true,
  target_rowcount: true,
  validation_custom_query_source_value: true,
  validation_custom_query_hive_value: true,
  incr_minvalue: true,
  incr_maxvalue: true,
  incr_minvalue_pending: true,
  incr_maxvalue_pending: true,
  last_size: true,
  last_rows: true,
  last_sql_sessions: true,
  last_execution: true,
  generated_hive_column_definition: true,
  generated_sqoop_query: true,
  generated_sqoop_options: true,
  generated_pk_columns: true,
  copy_finished: true
}

const exportTableReadOnly: ReadOnly<
  Schemas['ExportTableDetailsRead'],
  Schemas['ExportTableDetailsWrite']
> = {
  connection: true,
  target_schema: true,
  target_table: true,
  table_rowcount: true,
  target_rowcount: true,
  validation_custom_query_hive_value: true,
  validation_custom_query_target_value: true,
  incr_minvalue: true,
  incr_maxvalue: true,
  incr_minvalue_pending: true,
  incr_maxvalue_pending: true,
  last_size: true,
  last_rows: true,
  last_sql_sessions: true,
  last_execution: true
}

function withoutKeys(value: object, keys: object): Record<string, unknown> {
  return Object.fromEntries(
    Object.entries(value).filter(([key]) => !(key in keys))
  )
}

export const importTableWrite = (table: object) =>
  withoutKeys(table, importTableReadOnly)

export const exportTableWrite = (table: object) =>
  withoutKeys(table, exportTableReadOnly)
