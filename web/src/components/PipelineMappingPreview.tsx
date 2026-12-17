import { ArrowRight } from 'lucide-react'
import { text } from '../i18n'
import type { Mapping } from '../model'
import { isSingleTablePair, mappingNames } from '../schema'

export function PipelineMappingPreview({ mappings }: { mappings: Mapping[] }) {
  if (!mappings.length) return null
  return <details className="pipeline-mapping-preview" open><summary>{text.mappingRules} · {mappings.length}</summary><ul>{mappings.map(mapping => {
    const names = mappingNames(mapping)
    return <li key={mapping.id}><strong>{mapping.name}</strong><span className={`mapping-rule-badge ${isSingleTablePair(mapping) ? 'is-single' : ''}`}>{isSingleTablePair(mapping) ? text.singleTableRule : text.defaultMappingRule}</span><code>{names.sourceLabel}</code><ArrowRight size={14} aria-hidden="true" /><code>{names.targetLabel}</code></li>
  })}</ul></details>
}
