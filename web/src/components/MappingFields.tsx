import { ChevronDown, Settings2 } from 'lucide-react'
import { useId } from 'react'
import type { ReactNode } from 'react'
import { text } from '../i18n'
import type { DataMediaPair, Snapshot } from '../model'
import { isSingleTablePair } from '../schema'

export type MappingFieldRenderer = (path: string, hint?: string) => ReactNode

export function MappingFields({ pair, snapshot, field, singleTable = false, nameField }: {
  pair: DataMediaPair
  snapshot: Snapshot
  field: MappingFieldRenderer
  singleTable?: boolean
  nameField?: ReactNode
}) {
  const script = snapshot.scripts.find(item => item.id === pair.script_id)
  const heading = useId()
  const advancedPaths = ['source_table.key_columns', 'target_table.key_columns', 'script_id', 'pull_weight', 'push_weight', 'description']
  return <>
    <details className="mapping-advanced mapping-column-settings">
      <summary>
        <Settings2 size={16} aria-hidden="true" />
        <span><strong>列映射</strong><small>{pair.columns?.length ? `${pair.columns.length} 条规则` : '默认同步同名列'}</small></span>
        <ChevronDown size={17} aria-hidden="true" />
      </summary>
      <section className="mapping-fields-section" aria-labelledby={heading}>
        <div className="mapping-section-heading"><div><h3 id={heading}>{text.columns}</h3><p>{text.mappingColumnsHint}</p></div>{field('column_mode', '')}</div>
        {!singleTable && !isSingleTablePair(pair) && <p className="mapping-shared-columns">{text.mappingSharedColumnsHint}</p>}
        {field('columns', '')}
      </section>
    </details>
    <details className="mapping-advanced"><summary><Settings2 size={16} aria-hidden="true" /><span><strong>高级设置</strong><small>{text.mappingAdvancedHint}{script ? ` · ${script.name}` : ''}</small></span><ChevronDown size={17} aria-hidden="true" /></summary><div className="form-grid">{nameField}{advancedPaths.map(path => field(path))}</div></details>
  </>
}
