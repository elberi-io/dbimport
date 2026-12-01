import { useLocation, useNavigate } from 'react-router-dom'
import { useSearchImportTables } from '../../utils/queries'
import './Import.scss'
import '../../components/Loading.scss'
import { useCallback, useEffect, useMemo } from 'react'
import ViewBaseLayout from '../../components/ViewBaseLayout'
import { ImportSearchFilter } from '../../utils/interfaces'
import DbTables from './DbTables'

import { reverseMapEnumValue } from '../../utils/nameMappings'
import ImportActions from './ImportActions'

// const checkboxFilters = [
//   {
//     title: 'Import Type',
//     accessor: 'import_phase_type',
//     values: ['Full', 'Incremental', 'Oracle Flashback', 'MSSQL Change Tracking']
//   },
//   {
//     title: 'ETL Type',
//     accessor: 'etl_phase_type',
//     values: [
//       'Truncate and Insert',
//       'Insert only',
//       'Merge',
//       'Merge with History Audit',
//       'Only create external table',
//       'None'
//     ]
//   },
//   {
//     title: 'Import Tool',
//     accessor: 'import_tool',
//     values: ['Spark', 'Sqoop']
//   },
//   {
//     title: 'ETL Engine',
//     accessor: 'etl_engine',
//     values: ['Hive', 'Spark']
//   }
// ]

// const radioFilters = [
//   {
//     title: 'Last update from source',
//     accessor: 'last_update_from_source',
//     radioName: 'timestamp',
//     badgeContent: ['D', 'W', 'M', 'Y'],
//     values: ['Last Day', 'Last Week', 'Last Month', 'Last Year']
//   },
//   {
//     title: 'Include in Airflow',
//     accessor: 'include_in_airflow',
//     radioName: 'include_in_airflow',
//     badgeContent: ['t', 'f'],
//     values: ['True', 'False']
//   }
// ]

// const radioFilters = [
//   {
//     title: 'Last update from source',
//     accessor: 'last_update_from_source',
//     radioName: 'timestamp',
//     badgeContent: ['D', 'W', 'M', 'Y'],
//     values: ['Last Day', 'Last Week', 'Last Month', 'Last Year']
//   }
// ]

function Import() {
  const location = useLocation()
  const navigate = useNavigate()
  const query = new URLSearchParams(location.search)

  const validParams = [
    'connection',
    'database',
    'table',
    'include_in_airflow',
    'last_update_from_source',
    'import_phase_type',
    'import_tool',
    'etl_phase_type',
    'etl_engine'
  ]
  const allSearchParams = Array.from(query.keys())

  useEffect(() => {
    const hasInvalidParams = allSearchParams.some(
      (param) => !validParams.includes(param)
    )
    if (hasInvalidParams) {
      navigate('/import', { replace: true })
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [allSearchParams, navigate])

  const connection = query.get('connection') || null
  const database = query.get('database') || null
  const table = query.get('table') || null
  const includeInAirflow = query.has('include_in_airflow')
    ? query.get('include_in_airflow') === 'True'
      ? true
      : query.get('include_in_airflow') === 'False'
      ? false
      : null
    : null
  const lastUpdateFromSource = query.get('last_update_from_source') || null
  const importPhaseType = query.get('import_phase_type')
    ? reverseMapEnumValue(
        'import',
        'import_phase_type',
        query.get('import_phase_type') as string,
        true
      )
    : null
  const importTool = query.get('import_tool')
    ? reverseMapEnumValue(
        'import',
        'import_tool',
        query.get('import_tool') as string,
        true
      )
    : null
  const etlPhaseType = query.get('etl_phase_type')
    ? reverseMapEnumValue(
        'import',
        'etl_phase_type',
        query.get('etl_phase_type') as string,
        true
      )
    : null
  const etlEngine = query.get('etl_engine')
    ? reverseMapEnumValue(
        'import',
        'etl_engine',
        query.get('etl_engine') as string,
        true
      )
    : null

  const filters: ImportSearchFilter = useMemo(
    () => ({
      connection,
      database,
      table,
      include_in_airflow: includeInAirflow,
      import_phase_type: importPhaseType,
      import_tool: importTool,
      etl_phase_type: etlPhaseType,
      etl_engine: etlEngine
    }),
    [
      connection,
      database,
      table,
      includeInAirflow,
      importPhaseType,
      importTool,
      etlPhaseType,
      etlEngine
    ]
  )

  const { data, isLoading: isSearchLoading } = useSearchImportTables(filters)

  // const handleSelect = (filterKey: string, items: string[]) => {
  //   setSelectedFilters((prevFilters) => ({
  //     ...prevFilters,
  //     [filterKey]: items
  //   }))
  // }

  const parseTimestamp = (timestamp: string | null): Date | null => {
    if (!timestamp) {
      return null
    }

    const date = new Date(timestamp)
    if (Number.isNaN(date.getTime())) {
      console.error('Failed to parse timestamp:', timestamp)
      return null
    }
    return date
  }

  const getDateRange = useCallback((selection: string) => {
    const now = new Date()
    switch (selection) {
      case 'Last Day':
        return new Date(now.setDate(now.getDate() - 1))
      case 'Last Week':
        return new Date(now.setDate(now.getDate() - 7))
      case 'Last Month':
        return new Date(now.setMonth(now.getMonth() - 1))
      case 'Last Year':
        return new Date(now.setFullYear(now.getFullYear() - 1))
      default:
        return new Date(0)
    }
  }, [])

  const filteredData = useMemo(() => {
    if (!data || !Array.isArray(data.tables)) return []
    return data.tables.filter((row) => {
      const rowDate = parseTimestamp(row.last_update_from_source)

      // return [...checkboxFilters, ...radioFilters].every((filter) => {

      if (lastUpdateFromSource === null) return true

      const selectedRange = lastUpdateFromSource
      const startDate = getDateRange(selectedRange)

      if (!rowDate) return false
      return rowDate >= startDate

      // if (filter.accessor === 'include_in_airflow') {
      //   const airflowValue = row[filter.accessor] === true ? 'True' : 'False'
      //   return selectedItems.includes(airflowValue)
      // }

      // const accessorKey = filter.accessor as keyof typeof row
      // const displayKey = `${String(accessorKey)}_display` as keyof typeof row
      // const rowValue = (row[displayKey] ?? row[accessorKey]) as string

      // return selectedItems.includes(rowValue)
    })
  }, [data, lastUpdateFromSource, getDateRange])

  return (
    <>
      <ViewBaseLayout>
        <div className="header-container">
          <h1>Import</h1>
          <ImportActions tables={data?.tables} filters={filters} />
        </div>
        {/* <div className="filters"> */}
        {/* {checkboxFilters.map((filter, index) => (
            <DropdownCheckbox
              key={index}
              items={filter.values}
              title={filter.title}
              selectedItems={selectedFilters[filter.accessor] || []}
              onSelect={(items) => handleSelect(filter.accessor, items)}
              isOpen={openDropdown === filter.accessor}
              onToggle={(isOpen) =>
                handleDropdownToggle(filter.accessor, isOpen)
              }
            />
          ))} */}
        {/* {radioFilters.map((filter, index) => (
            <DropdownRadio
              key={index}
              items={filter.values}
              title={filter.title}
              radioName={filter.radioName}
              badgeContent={filter.badgeContent}
              selectedItem={selectedFilters[filter.accessor]?.[0] || null}
              onSelect={(items) => handleSelect(filter.accessor, items)}
              isOpen={openDropdown === filter.accessor}
              onToggle={(isOpen) =>
                handleDropdownToggle(filter.accessor, isOpen)
              }
            />
          ))}
        </div> */}

        {data &&
        data.tables &&
        Array.isArray(data.tables) &&
        data.headersRowInfo ? (
          <>
            <DbTables
              data={filteredData}
              headersRowInfo={data.headersRowInfo}
              queryKeyFilters={filters}
              isLoading={isSearchLoading}
            />
          </>
        ) : isSearchLoading ? (
          <div className="loading">Loading...</div>
        ) : (
          <div className="text-block">
            <p>No import tables yet.</p>
          </div>
        )}
      </ViewBaseLayout>
    </>
  )
}

export default Import
