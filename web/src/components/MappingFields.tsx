import { ChevronDown, Settings2 } from 'lucide-react'
import { useId } from 'react'
import type { ReactNode } from 'react'
import { text } from '../i18n'
import type { DataMediaPair, Snapshot } from '../model'
import { isSingleTablePair } from '../schema'
import { MappingColumnScope } from './MappingPresentation'

export type MappingFieldRenderer = (path: string, hint?: string) => ReactNode

export function MappingFields({ pair, snapshot, field, singleTable = false }: { pair: DataMediaPair; snapshot: Snapshot; field: MappingFieldRenderer; singleTable?: boolean }) {
  const script = snapshot.scripts.find(item => item.id === pair.script_id)
  const heading = useId()
  const advancedPaths = ['source_table.key_columns', 'target_table.key_columns', 'script_id', 'pull_weight', 'push_weight', 'description']
  return <>
    <section className="mapping-fields-section" aria-labelledby={heading}><div className="mapping-section-heading"><div><h3 id={heading}>{text.columns}</h3><p>{text.mappingColumnsHint}</p></div>{field('column_mode', '')}</div><MappingColumnScope pair={pair} />{!singleTable && !isSingleTablePair(pair) && <p className="mapping-shared-columns">{text.mappingSharedColumnsHint}</p>}{field('columns', '')}</section>
    <details className="mapping-advanced"><summary><Settings2 size={16} /><span><strong>{text.mappingAdvanced}</strong><small>{text.mappingAdvancedHint}{script ? ` · Lua: ${script.name}` : ''}</small></span><ChevronDown size={17} /></summary><div className="form-grid">{advancedPaths.map(path => field(path))}</div></details>
  </>
}
