import { Plus, Trash2 } from 'lucide-react'
import { text } from '../i18n'
import type { PropertyEntry } from '../schema'

export function PropertyEditor({ id, entries, disabled, onChange }: { id: string; entries: PropertyEntry[]; disabled: boolean; onChange: (entries: PropertyEntry[]) => void }) {
  return <div id={id} className="property-editor" role="group" aria-label={text.properties} aria-describedby={`${id}-hint`}>
    {entries.length > 0 && <div className="property-row property-headings" aria-hidden="true"><span>{text.propertyKey}</span><span>{text.propertyValue}</span><span /></div>}
    {entries.map((entry, index) => <div className="property-row" key={index}>
      <input aria-label={`${text.propertyKey} ${index + 1}`} placeholder="timeout" autoComplete="off" value={entry.key} disabled={disabled} onChange={event => onChange(entries.map((item, i) => i === index ? { ...item, key: event.target.value } : item))} />
      <input aria-label={`${text.propertyValue} ${index + 1}`} placeholder="10s" autoComplete="off" value={entry.value} disabled={disabled} onChange={event => onChange(entries.map((item, i) => i === index ? { ...item, value: event.target.value } : item))} />
      <button className="icon-button" type="button" aria-label={`${text.remove} ${text.properties} ${index + 1}`} disabled={disabled} onClick={() => onChange(entries.filter((_, i) => i !== index))}><Trash2 size={16} /></button>
    </div>)}
    <button className="button secondary small" type="button" disabled={disabled} onClick={() => onChange([...entries, { key: '', value: '' }])}><Plus size={15} />{text.addProperty}</button>
  </div>
}
