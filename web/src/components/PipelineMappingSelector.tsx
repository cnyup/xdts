import { ArrowRight } from 'lucide-react'
import { useState } from 'react'
import type { ReactNode } from 'react'
import { text } from '../i18n'
import type { Mapping } from '../model'
import { isSingleTablePair, mappingNames } from '../schema'
import { SearchField } from './Filters'

export function PipelineMappingSelector({ id, mappings, selected, disabled, onChange, action }: {
  id: string
  mappings: Mapping[]
  selected: string[]
  disabled: boolean
  onChange: (selected: string[]) => void
  action?: ReactNode
}) {
  const [search, setSearch] = useState('')
  const term = search.trim().toLocaleLowerCase()
  const selectedIDs = new Set(selected)
  const rows = mappings.map((mapping) => ({ mapping, ...mappingNames(mapping) }))
  const visible = rows.filter(({ mapping, sourceLabel, targetLabel }) =>
    selectedIDs.has(mapping.id) || [mapping.name, sourceLabel, targetLabel].some(value => value.toLocaleLowerCase().includes(term)),
  )
  return (
    <div id={id} className="pipeline-mapping-selector" role="group" aria-label={text.mappingConfiguration}>
      <div className="setup-mapping-toolbar">
        {mappings.length >= 6 && <SearchField label="搜索映射" placeholder="搜索映射名称或库表" value={search} onChange={setSearch} />}
        {mappings.length > 0 && <span role="status" className="muted">已选 {selected.length} 条</span>}
        {action}
      </div>
      {rows.length === 0 ? (
        <p className="callout">暂无库表映射。需要先指定要同步的表及写入位置。</p>
      ) : visible.length === 0 ? (
        <p className="callout">没有匹配的映射。可按源表、目标表或映射名称搜索。</p>
      ) : null}
      <div className="pipeline-mapping-options">
        {visible.map(({ mapping, sourceLabel, targetLabel }) => {
          const checked = selectedIDs.has(mapping.id)
          return (
            <label className={`pipeline-mapping-option${checked ? ' is-selected' : ''}`} key={mapping.id}>
              <input type="checkbox" value={mapping.id} checked={checked} disabled={disabled} onChange={(event) => onChange(event.target.checked ? [...selected, mapping.id] : selected.filter((value) => value !== mapping.id))} />
              <span>
                <strong>{mapping.name}</strong>
                <span className="pipeline-mapping-option-route"><code>{sourceLabel}</code><ArrowRight size={14} aria-hidden="true" /><code>{targetLabel}</code></span>
              </span>
              <span className={`mapping-rule-badge ${isSingleTablePair(mapping) ? 'is-single' : ''}`}>{isSingleTablePair(mapping) ? text.singleTableRule : '多表规则'}</span>
            </label>
          )
        })}
        {selected.filter(id => !mappings.some(mapping => mapping.id === id)).map(id => (
          <label className="pipeline-mapping-option is-missing" key={id}>
            <input type="checkbox" checked disabled={disabled} onChange={() => onChange(selected.filter(value => value !== id))} />
            <span>映射不可用 <code>{id}</code></span>
          </label>
        ))}
      </div>
      {mappings.length > 1 && (
        <details className="config-fold pipeline-mapping-guidance">
          <summary>{text.pipelineMappingPriorityTitle}</summary>
          <ul><li>{text.pipelineMappingPriority}</li><li>{text.pipelineMappingOverride}</li><li>{text.pipelineMappingConflict}</li></ul>
        </details>
      )}
    </div>
  )
}
