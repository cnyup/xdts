import { ArrowRight, Database } from 'lucide-react'
import { useId } from 'react'
import type { ReactNode } from 'react'
import { text } from '../i18n'
import type { DataMediaPair, Snapshot } from '../model'
import type { MappingScope } from './MappingEditor'
import { MappingFields } from './MappingFields'
import type { MappingFieldRenderer } from './MappingFields'
import { MappingPreview } from './MappingPresentation'

export function MappingForm({ pair, snapshot, field, scope, nameField }: {
  pair: DataMediaPair
  snapshot: Snapshot
  field: MappingFieldRenderer
  scope: MappingScope
  nameField?: ReactNode
}) {
  const id = useId()
  return (
    <div className="mapping-form">
      <div className="mapping-route" aria-label={text.tableMappingRoute}>
        <section className="mapping-endpoint mapping-source" aria-labelledby={`${id}-source-heading`}>
          <header><span className="mapping-endpoint-icon"><Database size={19} /></span><h3 id={`${id}-source-heading`}>{text.mappingSource}</h3></header>
          <div className="mapping-endpoint-fields">
            {field('source_table.schema', scope === 'pattern' ? text.mediaPatternHint : '')}
            {scope !== 'database' && field('source_table.name', scope === 'pattern' ? text.mappingSourceTableHint : '')}
          </div>
        </section>
        <div className="mapping-route-arrow" aria-hidden="true"><span /><ArrowRight size={23} /><span /></div>
        <section className="mapping-endpoint mapping-target" aria-labelledby={`${id}-target-heading`}>
          <header><span className="mapping-endpoint-icon"><Database size={19} /></span><h3 id={`${id}-target-heading`}>{text.mappingTarget}</h3></header>
          <div className="mapping-endpoint-fields">
            {field('target_table.schema', '留空时使用源库名。')}
            {scope !== 'database' && field('target_table.name', scope === 'pattern' ? text.mappingTargetTableHint : '留空时使用源表名。')}
          </div>
        </section>
      </div>
      {pair.source_table.schema && (scope !== 'table' || pair.source_table.name && pair.source_table.name !== '*') && <MappingPreview pair={pair} />}
      <MappingFields pair={pair} snapshot={snapshot} field={field} nameField={nameField} />
    </div>
  )
}
