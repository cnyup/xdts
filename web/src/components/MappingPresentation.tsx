import { ArrowRight, Table2 } from 'lucide-react'
import { text } from '../i18n'
import type { DataMediaPair } from '../model'
import { mappingNames } from '../schema'

export function MappingPreview({ pair }: { pair: DataMediaPair }) {
  const { sourceLabel, targetLabel } = mappingNames(pair)
  return <div className="mapping-preview" role="status" aria-live="polite" aria-label={text.mappingPreview}><span className="mapping-preview-label">{text.mappingPreview}</span><div className="mapping-preview-route"><code>{sourceLabel}</code><ArrowRight size={17} aria-hidden="true" /><code>{targetLabel}</code></div><p>{text.mappingPreviewHint}</p></div>
}

export function MappingColumnScope({ pair }: { pair: DataMediaPair }) {
  const { sourceLabel, targetLabel } = mappingNames(pair)
  return <div className="mapping-column-scope" role="group" aria-label={text.mappingColumnScope}><Table2 size={16} aria-hidden="true" /><span>{text.mappingColumnScope}</span><code>{sourceLabel}</code><ArrowRight size={15} aria-hidden="true" /><code>{targetLabel}</code></div>
}

