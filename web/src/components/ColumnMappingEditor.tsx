import { ArrowRight, Columns3, Plus, Trash2 } from 'lucide-react'
import { useId } from 'react'
import { text } from '../i18n'
import type { ColumnPair } from '../model'

export function ColumnMappingEditor({ columns, excluded, disabled, sourceTable = '', targetTable = '', onChange }: { columns: ColumnPair[]; excluded: boolean; disabled: boolean; sourceTable?: string; targetTable?: string; onChange: (columns: ColumnPair[]) => void }) {
  const regexHint = useId()
  const explicit = (name: string) => /^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(name) ? name : ''
  return <div className="column-editor">
    {columns.length === 0 ? <div className="mapping-columns-empty"><Columns3 size={22} /><strong>{text.allColumnsByName}</strong><span>{text.allColumnsByNameHint}</span></div> : <>
      <div className="column-editor-head" aria-hidden="true"><span>{text.columnMatchMode}</span><span>{text.sourceTableName} / {text.sourceColumn}</span><span /><span>{text.targetTableName} / {excluded ? text.columnResult : text.targetColumn}</span><span /></div>
      {columns.map((column, index) => {
        const regex = column.match_mode === 'REGEX'
        const update = (patch: Partial<ColumnPair>) => onChange(columns.map((item, i) => i === index ? { ...item, ...patch } : item))
        return <div className="column-row" key={index}>
          <select aria-label={`${text.columnMatchMode} ${index + 1}`} value={column.match_mode ?? 'EXACT'} disabled={disabled} onChange={event => update({ match_mode: event.target.value === 'REGEX' ? 'REGEX' : 'EXACT' })}><option value="EXACT">{text.exactMatch}</option><option value="REGEX">{text.regexMatch}</option></select>
          <div className="column-table-endpoint"><input aria-label={`${text.sourceTableName} ${index + 1}`} placeholder={text.sourceTableName} value={column.source_table} required disabled={disabled} onChange={event => update({ source_table: event.target.value })} /><input aria-label={`${regex ? text.sourceColumnPattern : text.sourceColumn} ${index + 1}`} placeholder={regex ? text.sourceColumnPattern : text.sourceColumn} value={column.source} required disabled={disabled} onChange={event => update({ source: event.target.value })} /></div>
          <ArrowRight size={16} aria-hidden="true" />
          <div className="column-table-endpoint"><input aria-label={`${text.targetTableName} ${index + 1}`} placeholder={text.targetTableName} value={column.target_table} required disabled={disabled} onChange={event => update({ target_table: event.target.value })} />{excluded ? <span className="mapping-column-excluded">{text.columnNotSynced}</span> : <input aria-label={`${regex ? text.targetColumnTemplate : text.targetColumn} ${index + 1}`} placeholder={regex ? text.targetColumnTemplate : text.targetColumn} value={column.target} required disabled={disabled} aria-describedby={regex ? regexHint : undefined} onChange={event => update({ target: event.target.value })} />}</div>
          <button className="icon-button" type="button" aria-label={`${text.remove} ${text.columns} ${index + 1}`} disabled={disabled} onClick={() => onChange(columns.filter((_, i) => i !== index))}><Trash2 size={16} /></button>
        </div>
      })}
    </>}
    <div className="column-editor-footer"><button className="button secondary small" type="button" disabled={disabled} onClick={() => onChange([...columns, { source_table: explicit(sourceTable), target_table: explicit(targetTable) || explicit(sourceTable), source: '', target: '' }])}><Plus size={15} />{text.addColumn}</button><span>{excluded ? text.excludedColumnsSummary : columns.length ? text.includedColumnsSummary : text.allColumnsSummary}</span></div>
    {columns.some(column => column.match_mode === 'REGEX') && <small className="column-help" id={regexHint}>{text.regexColumnHint}</small>}
  </div>
}
