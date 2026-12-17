import { useState } from 'react'
import type { FormEvent } from 'react'
import { text } from '../i18n'
import type { ColumnPair, Mapping } from '../model'
import { mappingRuleFields, normalizePairTables, pathValue, referenceLabel, setPath, validateDraft } from '../schema'
import { useConsole } from '../store'
import { ColumnMappingEditor } from './ColumnMappingEditor'
import { MappingForm } from './MappingForm'
import { CancelEdit, Modal } from './UI'

export function MappingEditor({ mapping, creating, onClose }: { mapping: Mapping; creating: boolean; onClose: () => void }) {
  const [draft, setDraft] = useState(mapping)
  const [targetTouched, setTargetTouched] = useState(!creating && Boolean(mapping.target_table.schema))
  const [sourceKeys, setSourceKeys] = useState(mapping.source_table.key_columns?.join(', ') ?? '')
  const [targetKeys, setTargetKeys] = useState(mapping.target_table.key_columns?.join(', ') ?? '')
  const [error, setError] = useState('')
  const [revision] = useState(() => useConsole.getState().snapshot.revision)
  const busy = useConsole(state => state.busy), snapshot = useConsole(state => state.snapshot), mutate = useConsole(state => state.mutate)
  const consumers = snapshot.pipelines.filter(pipeline => pipeline.mapping_ids.includes(mapping.id))
  const blocked = !creating && consumers.some(pipeline => snapshot.channels.some(channel => channel.id === pipeline.channel_id && channel.status !== 'STOP') || snapshot.commands.some(command => command.pipeline_id === pipeline.id && ['PENDING', 'SENT', 'RUNNING'].includes(command.status.toUpperCase())))

  function update(path: string, value: unknown) {
    if (path === 'source_table.key_columns') { setSourceKeys(String(value)); return }
    if (path === 'target_table.key_columns') { setTargetKeys(String(value)); return }
    if (path === 'target_table.schema') setTargetTouched(true)
    setDraft(current => {
      let next = setPath(current, path, value)
      if (path === 'source_table.schema' && !targetTouched) next = setPath(next, 'target_table.schema', value)
      return next
    })
  }

  async function submit(event: FormEvent) {
    event.preventDefault()
    const keys = (value: string) => value.split(',').map(item => item.trim()).filter(Boolean)
    const result: Mapping = { ...draft, ...normalizePairTables({ ...draft, source_table: { ...draft.source_table, key_columns: keys(sourceKeys) }, target_table: { ...draft.target_table, key_columns: keys(targetKeys) } }) }
    const validation = validateDraft('mappings', result, creating)
    if (validation) { setError(validation); return }
    if (await mutate('mappings', result, creating, revision)) onClose()
    else setError(useConsole.getState().error)
  }

  function field(path: string, hintOverride?: string) {
    const definition = mappingRuleFields.find(field => field.path === path)
    if (!definition) return null
    const value = pathValue(draft, path), id = `field-${path.replaceAll('.', '-')}`
    const label = path === 'source_table.key_columns' ? text.sourceKeys : path === 'target_table.key_columns' ? text.targetKeys : definition.label
    const hint = hintOverride ?? definition.hint
    const common = { id, required: definition.required, disabled: busy || blocked, 'aria-describedby': hint ? `${id}-hint` : undefined }
    let input
    if (definition.kind === 'columns') input = <ColumnMappingEditor columns={(value ?? []) as ColumnPair[]} excluded={draft.column_mode === 'EXCLUDE'} disabled={busy || blocked} sourceTable={draft.source_table.name} targetTable={draft.target_table.name} onChange={value => update(path, value)} />
    else if (definition.kind === 'reference' || definition.kind === 'select') {
      const options = definition.resource ? snapshot.scripts.map(item => ({ value: item.id, label: referenceLabel(snapshot, definition.resource!, item.id) })) : definition.options?.map(value => ({ value, label: text.options[value] ?? value })) ?? []
      input = <select {...common} value={typeof value === 'string' ? value : ''} onChange={event => update(path, event.target.value)}>{definition.kind === 'reference' && <option value="">{text.scriptNone}</option>}{options.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}</select>
    } else if (definition.kind === 'list') input = <input {...common} value={path === 'source_table.key_columns' ? sourceKeys : targetKeys} onChange={event => update(path, event.target.value)} />
    else if (definition.kind === 'number') input = <input {...common} type="number" min={definition.min} max={definition.max} step={1} value={typeof value === 'number' && Number.isFinite(value) ? value : ''} onChange={event => update(path, event.target.value === '' ? Number.NaN : Number(event.target.value))} />
    else if (definition.kind === 'textarea') input = <textarea {...common} rows={3} maxLength={definition.maxLength} value={typeof value === 'string' ? value : ''} onChange={event => update(path, event.target.value)} />
    else input = <input {...common} type="text" autoComplete="off" minLength={definition.minLength} maxLength={definition.maxLength} value={typeof value === 'string' ? value : ''} onChange={event => update(path, event.target.value)} />
    return <div className={`form-field ${definition.kind === 'columns' || definition.kind === 'textarea' ? 'full-width' : ''}`} key={path}>{definition.kind !== 'columns' && <label htmlFor={id}>{label}{definition.required && <span className="required"> *</span>}</label>}{input}{hint && <small id={`${id}-hint`}>{hint}</small>}</div>
  }

  return <Modal title={`${creating ? text.add : text.edit} ${text.mappings}`} description={text.multipleMappingsHint} onClose={onClose} dirty={draft!==mapping || sourceKeys!==(mapping.source_table.key_columns?.join(', ')??'') || targetKeys!==(mapping.target_table.key_columns?.join(', ')??'')} busy={busy} drawer wide persistent className="mapping-dialog"><form onSubmit={event => void submit(event)}><div className="dialog-body">
    {!creating && <p className="entity-id">{text.id}：{mapping.id}</p>}
    <div className="mapping-configuration-fields"><div className="form-field"><label htmlFor="mapping-name">{text.mappingName}<span className="required"> *</span></label><input id="mapping-name" required maxLength={512} value={draft.name} disabled={busy} onChange={event => update('name', event.target.value)} /></div><div className="form-field"><label htmlFor="mapping-description">{text.description}</label><input id="mapping-description" value={draft.description} disabled={busy} onChange={event => update('description', event.target.value)} /></div></div>
    {blocked && <p className="callout">{text.mappingRunningHint}</p>}
    <MappingForm pair={draft} snapshot={snapshot} field={field} />
    {error && <div className="form-error" role="alert">{error}</div>}
  </div><div className="dialog-footer"><CancelEdit busy={busy}/><button className="button primary" type="submit" disabled={busy}>{busy ? text.saving : text.save}</button></div></form></Modal>
}
