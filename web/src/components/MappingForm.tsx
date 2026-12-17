import { ArrowRight, Database } from 'lucide-react'
import { useId } from 'react'
import { text } from '../i18n'
import type { DataMediaPair, Snapshot } from '../model'
import { isSingleTablePair } from '../schema'
import { MappingFields } from './MappingFields'
import type { MappingFieldRenderer } from './MappingFields'
import { MappingPreview } from './MappingPresentation'

export function MappingForm({ pair, snapshot, field }: { pair: DataMediaPair; snapshot: Snapshot; field: MappingFieldRenderer }) {
  const single = isSingleTablePair(pair)
  const id = useId()
  return <div className="mapping-form">
    <div className="mapping-context mapping-rule-only"><div className="mapping-rule-summary"><span className={`mapping-rule-badge ${single ? 'is-single' : ''}`}>{single ? text.singleTableRule : text.defaultMappingRule}</span><p>{single ? text.singleRuleEffect : text.defaultRuleEffect}</p></div></div>
    <div className="mapping-route" aria-label={text.tableMappingRoute}>
      <section className="mapping-endpoint mapping-source" aria-labelledby={`${id}-source-heading`}>
        <header><span className="mapping-endpoint-icon"><Database size={19} /></span><div><h3 id={`${id}-source-heading`}>{text.mappingSource}</h3><p>{text.sourceMappingHint}</p></div></header>
        <div className="mapping-endpoint-fields">{field('source_table.schema', text.mappingDatabaseHint)}{field('source_table.name', text.mappingSourceTableHint)}</div>
      </section>
      <div className="mapping-route-arrow" aria-hidden="true"><span /><ArrowRight size={23} /><span /></div>
      <section className="mapping-endpoint mapping-target" aria-labelledby={`${id}-target-heading`}>
        <header><span className="mapping-endpoint-icon"><Database size={19} /></span><div><h3 id={`${id}-target-heading`}>{text.mappingTarget}</h3><p>{text.targetMappingHint}</p></div></header>
        <div className="mapping-endpoint-fields">{field('target_table.schema', text.mappingTargetDatabaseHint)}{field('target_table.name', text.mappingTargetTableHint)}</div>
      </section>
    </div>
    <MappingPreview pair={pair} />
    <MappingFields pair={pair} snapshot={snapshot} field={field} />
  </div>
}
