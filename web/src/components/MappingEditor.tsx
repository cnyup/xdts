import { useEffect, useId, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { text } from '../i18n'
import type { ColumnPair, Mapping } from '../model'
import { exactMediaName, isSingleTablePair, mappingRuleFields, normalizePairTables, pathValue, referenceLabel, setPath, suggestResourceName, validateDraft } from '../schema'
import { useConsole } from '../store'
import { ColumnMappingEditor } from './ColumnMappingEditor'
import { MappingForm } from './MappingForm'
import { CancelEdit, Modal } from './UI'

export type MappingScope = 'table' | 'database' | 'pattern'

const scopes: { value: MappingScope; label: string; description: string }[] = [
  { value: 'table', label: '单表', description: '选择一张源表' },
  { value: 'database', label: '整库', description: '同步源库中的全部表' },
  { value: 'pattern', label: '名称模式', description: '按通配符、分片或正则匹配' },
]

function currentScope(mapping: Mapping): MappingScope {
  if (isSingleTablePair(mapping) && exactMediaName(mapping.target_table.schema) &&
    (!mapping.target_table.name || mapping.target_table.name === '*' || exactMediaName(mapping.target_table.name))) return 'table'
  if (exactMediaName(mapping.source_table.schema) && exactMediaName(mapping.target_table.schema) &&
    (!mapping.source_table.name || mapping.source_table.name === '*') &&
    (!mapping.target_table.name || mapping.target_table.name === '*')) return 'database'
  return 'pattern'
}

export function MappingEditor({ mapping, creating, onClose, onSaved }: {
  mapping: Mapping
  creating: boolean
  onClose: () => void
  onSaved?: (saved: Mapping) => void
}) {
  const [scope, setScope] = useState<MappingScope | ''>(creating ? '' : currentScope(mapping))
  const originalScope = creating ? '' : currentScope(mapping)
  const [draft, setDraft] = useState(mapping)
  const [targetTouched, setTargetTouched] = useState(!creating && Boolean(mapping.target_table.schema))
  const originalSourceKeys = mapping.source_table.key_columns?.join(', ') ?? ''
  const originalTargetKeys = mapping.target_table.key_columns?.join(', ') ?? ''
  const [sourceKeys, setSourceKeys] = useState(originalSourceKeys)
  const [targetKeys, setTargetKeys] = useState(originalTargetKeys)
  const [error, setError] = useState('')
  const errorBox = useRef<HTMLDivElement>(null)
  const idPrefix = useId()
  const [revision] = useState(() => useConsole.getState().snapshot.revision)
  const busy = useConsole(state => state.busy)
  const snapshot = useConsole(state => state.snapshot)
  const mutate = useConsole(state => state.mutate)
  const consumers = snapshot.pipelines.filter(pipeline => pipeline.mapping_ids.includes(mapping.id))
  const blocked = !creating && consumers.some(pipeline =>
    snapshot.channels.some(channel => channel.id === pipeline.channel_id && channel.status !== 'STOP') ||
    snapshot.commands.some(command => command.pipeline_id === pipeline.id && ['PENDING', 'SENT', 'RUNNING'].includes(command.status.toUpperCase())),
  )
  const scopedPair: Mapping = scope === 'database' ? {
    ...draft,
    source_table: { ...draft.source_table, name: '*' },
    target_table: { ...draft.target_table, name: '*' },
  } : draft
  const pair: Mapping = scopedPair.target_table.schema ? scopedPair : {
    ...scopedPair,
    target_table: { ...scopedPair.target_table, schema: scopedPair.source_table.schema },
  }
  const sourceSchema = pair.source_table.schema.trim()
  const sourceTable = pair.source_table.name.trim() || '*'
  const targetSchema = pair.target_table.schema.trim()
  const targetTable = pair.target_table.name.trim() || sourceTable
  const suggested = creating && scope && sourceSchema
    ? suggestResourceName(`${sourceSchema}.${sourceTable} → ${targetSchema || sourceSchema}.${targetTable === '*' ? sourceTable : targetTable}`, snapshot.mappings.map(item => item.name))
    : ''

  useEffect(() => {
    if (error) errorBox.current?.scrollIntoView?.({ block: 'nearest' })
  }, [error])

  function update(path: string, value: unknown) {
    if (path === 'source_table.key_columns') { setSourceKeys(String(value)); return }
    if (path === 'target_table.key_columns') { setTargetKeys(String(value)); return }
    if (path === 'target_table.schema') setTargetTouched(true)
    setDraft(current => {
      let next = setPath(current, path, value)
      if (path === 'source_table.schema' && !targetTouched) {
        next = setPath(next, 'target_table.schema', value)
      }
      return next
    })
  }

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (!scope) { setError('请选择同步范围。'); return }
    if (scope !== 'pattern' && !blocked && (!exactMediaName(sourceSchema) || !exactMediaName(targetSchema))) {
      setError('请填写具体的源库和目标库名称。使用通配符或正则时请选择「名称模式」。')
      return
    }
    if (scope === 'table' && !blocked && (!exactMediaName(sourceTable) || targetTable !== '*' && !exactMediaName(targetTable))) {
      setError('请填写具体的源表名称。目标表留空时沿用源表名。')
      return
    }
    const keys = (value: string) => value.split(',').map(item => item.trim()).filter(Boolean)
    const result = { ...pair, ...normalizePairTables({
      ...pair,
      source_table: { ...pair.source_table, key_columns: keys(sourceKeys) },
      target_table: { ...pair.target_table, key_columns: keys(targetKeys) },
    }) }
    result.name = draft.name.trim() || suggested
    const validation = validateDraft('mappings', result, creating)
    if (validation) { setError(validation); return }
    const saved = await mutate('mappings', result, creating, revision)
    if (saved && 'source_table' in saved) {
      onSaved?.(saved)
      onClose()
    } else setError(useConsole.getState().error)
  }

  function field(path: string, hintOverride?: string) {
    const definition = mappingRuleFields.find(field => field.path === path)
    if (!definition) return null
    const value = pathValue(path === 'target_table.schema' ? draft : pair, path)
    const id = `${idPrefix}-${path.replaceAll('.', '-')}`
    const label = path === 'source_table.key_columns' ? text.sourceKeys : path === 'target_table.key_columns' ? text.targetKeys : definition.label
    const hint = hintOverride ?? definition.hint
    const common = {
      id,
      required: (definition.required && path !== 'target_table.schema') || scope === 'table' && path === 'source_table.name',
      disabled: busy || (blocked && path !== 'description'),
      'aria-describedby': hint ? `${id}-hint` : undefined,
    }
    let input
    if (definition.kind === 'columns') {
      input = <ColumnMappingEditor columns={(value ?? []) as ColumnPair[]} excluded={pair.column_mode === 'EXCLUDE'} disabled={busy || blocked} sourceTable={pair.source_table.name} targetTable={pair.target_table.name} onChange={value => update(path, value)} />
    } else if (definition.kind === 'reference' || definition.kind === 'select') {
      const options = definition.resource ? snapshot.scripts.map(item => ({ value: item.id, label: referenceLabel(snapshot, definition.resource!, item.id) })) : definition.options?.map(value => ({ value, label: text.options[value] ?? value })) ?? []
      input = <select {...common} value={typeof value === 'string' ? value : ''} onChange={event => update(path, event.target.value)}>{definition.kind === 'reference' && <option value="">{text.scriptNone}</option>}{options.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}</select>
    } else if (definition.kind === 'list') {
      input = <input {...common} value={path === 'source_table.key_columns' ? sourceKeys : targetKeys} onChange={event => update(path, event.target.value)} />
    } else if (definition.kind === 'number') {
      input = <input {...common} type="number" min={definition.min} max={definition.max} step={1} value={typeof value === 'number' && Number.isFinite(value) ? value : ''} onChange={event => update(path, event.target.value === '' ? Number.NaN : Number(event.target.value))} />
    } else if (definition.kind === 'textarea') {
      input = <textarea {...common} rows={3} maxLength={definition.maxLength} value={typeof value === 'string' ? value : ''} onChange={event => update(path, event.target.value)} />
    } else {
      const emptySingleTable = scope === 'table' && path.endsWith('.name') && value === '*'
      input = <input {...common} type="text" autoComplete="off" minLength={definition.minLength} maxLength={definition.maxLength} value={typeof value === 'string' && !emptySingleTable ? value : ''} onChange={event => update(path, event.target.value)} />
    }
    return <div className={`form-field ${definition.kind === 'columns' || definition.kind === 'textarea' ? 'full-width' : ''}`} key={path}>{definition.kind !== 'columns' && <label htmlFor={id}>{label}{common.required && <span className="required"> *</span>}</label>}{input}{hint && <small id={`${id}-hint`}>{hint}</small>}</div>
  }

  const nameField = <div className="form-field">
    <label htmlFor={`${idPrefix}-name`}>{text.mappingName}</label>
    <input id={`${idPrefix}-name`} maxLength={512} value={draft.name} placeholder={creating ? suggested || '留空自动命名' : undefined} required={!creating} disabled={busy} onChange={event => update('name', event.target.value)} />
  </div>

  return (
    <Modal title={`${creating ? text.add : text.edit} ${text.mappings}`} description="确定要同步的源库表及其写入位置。" onClose={onClose} dirty={draft !== mapping || scope !== originalScope || sourceKeys !== originalSourceKeys || targetKeys !== originalTargetKeys} busy={busy} drawer wide persistent className="mapping-dialog">
      <form onSubmit={event => void submit(event)} onInvalidCapture={event => {
        if (event.target instanceof HTMLElement) {
          const details = event.target.closest('details')
          if (details) details.open = true
        }
      }}>
        <div className="dialog-body">
          {blocked && <p className="callout">{text.mappingRunningHint}</p>}
          {!creating && <div className="mapping-configuration-fields">{nameField}</div>}
          <fieldset className="mapping-scope">
            <legend>同步范围</legend>
            <div className="mapping-scope-options">
              {scopes.map(option => (
                <label className="mapping-scope-option" key={option.value}>
                  <input type="radio" name={`${idPrefix}-scope`} checked={scope === option.value} disabled={busy || blocked} onChange={() => setScope(option.value)} />
                  <span><strong>{option.label}</strong><small>{option.description}</small></span>
                </label>
              ))}
            </div>
          </fieldset>
          {scope && <MappingForm pair={pair} snapshot={snapshot} field={field} scope={scope} nameField={creating ? nameField : undefined} />}
          {error && <div ref={errorBox} className="form-error" role="alert">{error}</div>}
        </div>
        <div className="dialog-footer">
          <CancelEdit busy={busy} />
          <button className="button primary" type="submit" disabled={busy || !scope}>{busy ? text.saving : text.save}</button>
        </div>
      </form>
    </Modal>
  )
}
