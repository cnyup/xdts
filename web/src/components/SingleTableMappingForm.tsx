import { ArrowRight, GitBranch } from 'lucide-react'
import { text } from '../i18n'
import type { DataMediaPair, Snapshot } from '../model'
import { mappingNames } from '../schema'
import { MappingFields } from './MappingFields'
import type { MappingFieldRenderer } from './MappingFields'
import { MappingPreview } from './MappingPresentation'

export function SingleTableMappingForm({ pair, defaultRule, mappingName, snapshot, field, sourceDatabaseFixed }: { pair: DataMediaPair; defaultRule?: DataMediaPair; mappingName: string; snapshot: Snapshot; field: MappingFieldRenderer; sourceDatabaseFixed: boolean }) {
  const origin = defaultRule ? mappingNames(defaultRule) : undefined
  return <div className="mapping-form single-table-form">
    <section className="single-rule-origin" aria-label={text.singleRuleOrigin}><GitBranch size={21} /><div><span>{text.singleRuleOrigin}</span>{origin && <div className="single-rule-origin-route"><code>{origin.sourceLabel}</code><ArrowRight size={15} /><code>{origin.targetLabel}</code></div>}<p>{text.mappingConfiguration}：{mappingName || text.mappingName}</p></div><span className="mapping-rule-badge is-single">{text.singleTableRule}</span></section>
    <section className="single-table-selection"><h3>{text.singleTableSelection}</h3><p>{text.singleRuleEffect}</p><div className="single-table-selection-grid"><div><h4>{text.sourceMedia}</h4>{field('source_table.schema', sourceDatabaseFixed ? text.singleTableDatabaseFixed : text.singleTableDatabaseRequired)}{field('source_table.name', text.singleTableRequired)}</div><ArrowRight size={22} className="single-table-selection-arrow" aria-hidden="true" /><div><h4>{text.targetMedia}</h4>{field('target_table.schema', text.singleTableTargetDatabase)}{field('target_table.name', text.mappingTargetTableHint)}</div></div></section>
    <MappingPreview pair={pair} />
    <MappingFields pair={pair} snapshot={snapshot} field={field} singleTable />
  </div>
}
