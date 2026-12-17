import { useEffect, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { errorMessage } from '../api'
import { text, pageTitle } from '../i18n'
import type { ColumnPair, Entity, Resource } from '../model'
import { entityList } from '../model'
import { definitions, parseProperties, pathValue, referenceLabel, setPath, validateDraft } from '../schema'
import type { Field } from '../schema'
import { useConsole } from '../store'
import {
  interpretationEditingBlocked,
  pipelineEndpointsEditable,
  pipelineEndpointSources,
  sourceIdentityEditingLocked,
  sourceOwnerNode,
} from '../selectors'
import { CancelEdit, Modal } from './UI'
import { LuaScriptHelp } from './LuaScriptHelp'
import { LazyLuaEditor } from './LazyLuaEditor'
import { PropertyEditor } from './PropertyEditor'
import { ColumnMappingEditor } from './ColumnMappingEditor'
import { MappingEditor } from './MappingEditor'
import { PipelineMappingPreview } from './PipelineMappingPreview'
import { PipelineMappingSelector } from './PipelineMappingSelector'
import { AlarmRuleEditor, ReceiverEditor } from './AlarmEditors'

interface EditorProps {
  onSaved?: () => void
  resource: Resource
  entity: Entity
  creating: boolean
  onClose: () => void
}

export function EntityEditor(props: EditorProps) {
  if (props.resource === 'alarm_rules' && 'monitor_name' in props.entity)
    return <AlarmRuleEditor rule={props.entity} creating={props.creating} onClose={props.onClose} />
  if (props.resource === 'notification_receivers' && 'kind' in props.entity)
    return <ReceiverEditor receiver={props.entity} creating={props.creating} onClose={props.onClose} />
  return props.resource === 'mappings' && 'source_table' in props.entity ? (
    <MappingEditor mapping={props.entity} creating={props.creating} onClose={props.onClose} />
  ) : (
    <ResourceEditor {...props} />
  )
}

function ResourceEditor({ resource, entity, creating, onClose, onSaved }: EditorProps) {
  const [draft, setDraft] = useState(() =>
    'advertise' in entity && /\.xdts\.invalid:\d+$/.test(entity.advertise) ? { ...entity, advertise: '' } : entity,
  )
  const [review, setReview] = useState<{ result: Entity; title: string; summary: string; warning: string }>()
  const [error, setError] = useState('')
  const errorBox = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (error) errorBox.current?.scrollIntoView?.({ block: 'nearest' })
  }, [error])
  const [revision] = useState(() => useConsole.getState().snapshot.revision)
  const [jsonInputs, setJSONInputs] = useState<Record<string, string>>(() =>
    Object.fromEntries(
      definitions[resource].fields
        .filter((field) => field.kind === 'json')
        .map((field) => [field.path, JSON.stringify(pathValue(entity, field.path) ?? {}, null, 2)]),
    ),
  )
  const [listInputs, setListInputs] = useState<Record<string, string>>(() =>
    Object.fromEntries(
      definitions[resource].fields
        .filter((field) => field.kind === 'list')
        .map((field) => {
          const value = pathValue(entity, field.path)
          return [field.path, Array.isArray(value) ? value.join(field.multiline ? '\n' : ', ') : '']
        }),
    ),
  )
  const [properties, setProperties] = useState(() => {
    const value = pathValue(entity, 'properties')
    return value && typeof value === 'object'
      ? Object.entries(value).map(([key, item]) => ({ key, value: String(item) }))
      : []
  })
  const [original] = useState({ draft, jsonInputs, listInputs, properties })
  const dirty =
    original.draft !== draft ||
    original.jsonInputs !== jsonInputs ||
    original.listInputs !== listInputs ||
    original.properties !== properties
  const busy = useConsole((state) => state.busy)
  const snapshot = useConsole((state) => state.snapshot)
  const mutate = useConsole((state) => state.mutate)
  const editingBlocked = !creating && resource === 'sources' && interpretationEditingBlocked(snapshot, entity.id)
  const sourceIdentityLocked = !creating && resource === 'sources' && sourceIdentityEditingLocked(snapshot, entity.id)
  const update = (path: string, value: unknown) =>
    setDraft((current) => {
      const next = setPath(current, path, value)
      if (path === 'auto_repair' && !value) return setPath(next, 'repair_delete', false)
      return next
    })

  async function submit(event: FormEvent) {
    event.preventDefault()
    let result = draft
    for (const [path, value] of Object.entries(listInputs)) {
      const multiline = definitions[resource].fields.find((field) => field.path === path)?.multiline
      result = setPath(
        result,
        path,
        value
          .split(multiline ? /[,\r\n]/ : ',')
          .map((item) => item.trim())
          .filter(Boolean),
      )
    }
    try {
      for (const [path, input] of Object.entries(jsonInputs)) {
        const value: unknown = JSON.parse(input)
        if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error(text.invalidJSON)
        result = setPath(result, path, value)
      }
    } catch {
      setError(text.invalidJSON)
      return
    }
    try {
      if (resource === 'sources') result = setPath(result, 'properties', parseProperties(properties))
    } catch (error) {
      setError(errorMessage(error))
      return
    }
    if (resource === 'channels' && !creating) {
      result = { ...result }
      Reflect.deleteProperty(result, 'status')
    }
    if (resource === 'nodes') {
      if ('advertise' in result && result.advertise && !result.advertise.includes('://')) {
        const address = result.advertise.trim()
        result = {
          ...result,
          advertise: 'tls://' + address + (address.includes(':') && !address.endsWith(']') ? '' : ':8082'),
        }
      }
      result = { ...result }
      for (const field of ['status', 'last_seen', 'config_revision', 'system']) Reflect.deleteProperty(result, field)
    }
    if (resource === 'pipelines' && 'parameters' in result) {
      const sourceID = result.source_id,
        targetID = result.target_id
      if (
        (creating || sourceID !== pathValue(entity, 'source_id') || targetID !== pathValue(entity, 'target_id')) &&
        (!sourceOwnerNode(
          snapshot,
          snapshot.sources.find((source) => source.id === sourceID),
        ) ||
          !sourceOwnerNode(
            snapshot,
            snapshot.sources.find((source) => source.id === targetID),
          ))
      ) {
        setError(text.ownershipMissing)
        return
      }
      result = { ...result, parameters: { ...result.parameters } }
      for (const field of ['select_nodes', 'extract_nodes', 'load_nodes']) Reflect.deleteProperty(result, field)
      Reflect.deleteProperty(result.parameters, 'canal_id')
    }
    const validation = validateDraft(resource, result, creating)
    if (validation) {
      setError(validation)
      return
    }
    setError('')
    if (resource === 'consistency_checks' && 'auto_repair' in result && result.auto_repair) {
      const scope = result.include?.join('、') || '全部目标表'
      const exclude = result.exclude?.length ? '，排除 ' + result.exclude.join('、') : ''
      const action = result.repair_delete ? '。将删除仅目标端存在的行，删除后无法撤销。' : '。保留仅目标端存在的行。'
      setReview({
        result,
        title: '确认启用自动修复',
        summary: referenceLabel(snapshot, 'pipelines', result.pipeline_id) + ' · ' + scope + exclude,
        warning: `将按主键写入目标库，每表每次最多修复 ${result.repair_limit} 个主键${action}`,
      })
      return
    }
    if (
      resource === 'users' &&
      'role' in entity &&
      'role' in result &&
      (entity.role !== result.role || (creating && result.role !== 'VIEWER'))
    ) {
      const roleName = (id: string) => snapshot.roles.find((r) => r.id === id)?.name ?? text.options[id] ?? id
      const from = creating ? '' : roleName(entity.role) + ' → '
      setReview({
        result,
        title: '确认分配角色',
        summary: result.username + ' · ' + from + roleName(result.role),
        warning: creating ? '账号创建后将获得该角色的全部权限。' : '调整后，原会话会失效，该用户需要重新登录。',
      })
      return
    }
    await save(result)
  }
  async function save(result: Entity) {
    if (busy) return
    if (await mutate(resource, result, creating, revision)) {
      onSaved?.()
      onClose()
    } else setError(useConsole.getState().error)
  }

  function renderField(field: Field) {
    const value = pathValue(draft, field.path)
    const id = `field-${field.path.replaceAll('.', '-')}`
    const hint =
      field.kind === 'password'
        ? `${creating ? text.newSecretHint : text.secretHint}${field.hint ? `；${field.hint}` : ''}`
        : field.hint
    const relationLocked =
      !creating &&
      ((resource === 'consistency_checks' && field.path === 'pipeline_id') ||
        (resource === 'sources' && field.path === 'node_id' && !!pathValue(entity, 'node_id')) ||
        (resource === 'pipelines' &&
          (field.path === 'channel_id' ||
            (['source_id', 'target_id'].includes(field.path) &&
              'parameters' in entity &&
              !pipelineEndpointsEditable(snapshot, entity)))) ||
        (resource === 'nodes' &&
          ['advertise', 'listen'].includes(field.path) &&
          'status' in entity &&
          entity.status === 'ONLINE'))
    const interpretationLocked =
      editingBlocked && field.path !== 'description' && !(resource === 'sources' && field.path === 'name')
    const identityLocked = sourceIdentityLocked && ['host', 'port', 'database'].includes(field.path)
    const common = {
      id,
      disabled:
        busy ||
        (field.path === 'repair_delete' && !pathValue(draft, 'auto_repair')) ||
        field.unsupported ||
        relationLocked ||
        interpretationLocked ||
        identityLocked ||
        (!creating &&
          resource === 'pipelines' &&
          [
            'parameters.selector_mode',
            'parameters.start_position.file',
            'parameters.start_position.offset',
            'parameters.start_position.gtid',
          ].includes(field.path)),
      required: field.required || (creating && field.kind === 'password' && resource === 'users'),
      'aria-describedby': identityLocked ? 'source-identity-hint' : hint ? `${id}-hint` : undefined,
    }
    let input
    if (field.kind === 'boolean') {
      input = (
        <label className="toggle-row">
          <input
            {...common}
            type="checkbox"
            checked={value === true}
            onChange={(event) => update(field.path, event.target.checked)}
          />
          <span>{field.label}</span>
        </label>
      )
    } else if (field.kind === 'references') {
      input = (
        <PipelineMappingSelector
          id={id}
          mappings={snapshot.mappings}
          selected={Array.isArray(value) ? (value as string[]) : []}
          disabled={Boolean(common.disabled)}
          onChange={(value) => update(field.path, value)}
        />
      )
    } else if (field.kind === 'select' || field.kind === 'reference') {
      let candidates = field.resource ? entityList(snapshot, field.resource) : []
      if (resource === 'pipelines' && field.resource === 'sources' && 'parameters' in entity)
        candidates = pipelineEndpointSources(snapshot, entity, field.path === 'source_id' ? 'source' : 'target')
      const options = field.resource
        ? candidates.map((item) => ({ value: item.id, label: referenceLabel(snapshot, field.resource!, item.id) }))
        : (field.options?.map((option) => ({ value: option, label: text.options[option] ?? option })) ?? [])
      if (resource === 'users' && field.path === 'role') {
        options.push(...snapshot.roles.map((role) => ({ value: role.id, label: role.name })))
      }
      input = (
        <select
          {...common}
          value={typeof value === 'string' ? value : ''}
          onChange={(event) => update(field.path, event.target.value)}
        >
          {field.kind === 'reference' && <option value="">{'—'}</option>}
          {options.map((option) => (
            <option key={option.value} value={option.value} disabled={field.disabledOptions?.includes(option.value)}>
              {option.label}
            </option>
          ))}
        </select>
      )
    } else if (field.kind === 'node') {
      const ids: string[] = Array.isArray(value) ? value.filter((item): item is string => typeof item === 'string') : []
      input = (
        <select
          {...common}
          value={ids.length === 1 ? ids[0] : ''}
          onChange={(event) => update(field.path, event.target.value ? [event.target.value] : [])}
        >
          <option value="">—</option>
          {snapshot.nodes.map((node) => (
            <option key={node.id} value={node.id}>
              {node.name}
            </option>
          ))}
        </select>
      )
    } else if (field.kind === 'columns') {
      const columns: ColumnPair[] = Array.isArray(value) ? (value as ColumnPair[]) : []
      input = (
        <ColumnMappingEditor
          columns={columns}
          excluded={pathValue(draft, 'column_mode') === 'EXCLUDE'}
          disabled={busy}
          onChange={(columns) => update(field.path, columns)}
        />
      )
    } else if (field.kind === 'json') {
      input = (
        <textarea
          {...common}
          className="mono"
          rows={9}
          value={jsonInputs[field.path] ?? '{}'}
          onChange={(event) => setJSONInputs((current) => ({ ...current, [field.path]: event.target.value }))}
        />
      )
    } else if (field.kind === 'properties') {
      input = <PropertyEditor id={id} entries={properties} disabled={!!common.disabled} onChange={setProperties} />
    } else if (resource === 'scripts' && field.path === 'script') {
      input = (
        <>
          <LazyLuaEditor
            id={id}
            value={typeof value === 'string' ? value : ''}
            readOnly={Boolean(common.disabled)}
            ariaLabel={field.label}
            ariaDescribedBy={hint ? `${id}-hint` : undefined}
            onChange={(updateValue) => update(field.path, updateValue)}
          />
          <LuaScriptHelp editor onUse={common.disabled ? undefined : (example) => update(field.path, example.code)} />
        </>
      )
    } else if (field.kind === 'textarea') {
      input = (
        <textarea
          {...common}
          rows={resource === 'scripts' && field.path === 'script' ? 12 : 3}
          className={field.path === 'script' ? 'mono' : undefined}
          maxLength={field.maxLength}
          spellCheck={field.path === 'script' ? false : undefined}
          value={typeof value === 'string' ? value : ''}
          onChange={(event) => update(field.path, event.target.value)}
        />
      )
    } else if (field.kind === 'list') {
      input = field.multiline ? (
        <textarea
          {...common}
          className="mono"
          rows={4}
          spellCheck={false}
          value={listInputs[field.path] ?? ''}
          onChange={(event) => setListInputs((current) => ({ ...current, [field.path]: event.target.value }))}
        />
      ) : (
        <input
          {...common}
          value={listInputs[field.path] ?? ''}
          onChange={(event) => setListInputs((current) => ({ ...current, [field.path]: event.target.value }))}
        />
      )
    } else if (field.kind === 'number') {
      input = (
        <input
          {...common}
          type="number"
          min={field.min}
          max={field.max}
          step={field.path === 'threshold' ? 'any' : 1}
          value={typeof value === 'number' && Number.isFinite(value) ? value : ''}
          onChange={(event) => update(field.path, event.target.value === '' ? Number.NaN : Number(event.target.value))}
        />
      )
    } else {
      input = (
        <input
          {...common}
          type={field.kind === 'password' ? 'password' : 'text'}
          minLength={field.minLength}
          maxLength={field.maxLength}
          autoComplete={field.kind === 'password' ? 'new-password' : 'off'}
          value={typeof value === 'string' ? value : ''}
          onChange={(event) => update(field.path, event.target.value)}
        />
      )
    }
    return (
      <div
        className={`form-field ${field.multiline || ['textarea', 'columns', 'properties', 'json', 'references'].includes(field.kind ?? '') ? 'full-width' : ''}`}
        key={field.path}
      >
        {field.kind !== 'boolean' && field.kind !== 'columns' && (
          <label htmlFor={field.kind === 'properties' || field.kind === 'references' ? undefined : id}>
            {field.label}
            {field.required && <span className="required"> *</span>}
          </label>
        )}
        {input}
        {field.path === 'mapping_ids' && (
          <PipelineMappingPreview
            mappings={snapshot.mappings.filter((mapping) => Array.isArray(value) && value.includes(mapping.id))}
          />
        )}
        {hint && <small id={`${id}-hint`}>{hint}</small>}
      </div>
    )
  }

  const fields = definitions[resource].fields
  const groups = new Map<string, Field[]>()
  for (const field of fields) {
    let title = field.section ?? text.basic
    if (resource === 'nodes' && ['advertise', 'listen'].includes(field.path)) title = '网络选项'
    if (resource === 'pipelines') {
      const name = field.path.replace('parameters.', '')
      if (name === 'mapping_ids') title = '库表映射'
      if (
        [
          'fullsync_mode',
          'pending_max_bytes',
          'fullsync_rows_per_second',
          'max_write_qps',
          'max_events_per_second',
        ].includes(name)
      )
        title = '全量与限速'
      if (name.startsWith('skip_') || ['full_column_match', 'dry_run', 'use_table_transform', 'home'].includes(name))
        title = '高级选项'
    }
    if (!groups.has(title)) groups.set(title, [])
    groups.get(title)!.push(field)
  }
  const sections =
    resource === 'pipelines'
      ? [text.basic, text.assignment, '库表映射', text.execution, '全量与限速', text.position, '高级选项']
      : [...groups.keys()]
  function renderGroup(title: string) {
    const content = <div className="form-grid">{groups.get(title)?.map(renderField)}</div>
    if (['网络选项', '全量与限速', text.position, '高级选项'].includes(title)) {
      return (
        <details className="config-fold" key={title}>
          <summary>{title}</summary>
          {content}
        </details>
      )
    }
    return (
      <fieldset key={title}>
        <legend>{title}</legend>
        {content}
      </fieldset>
    )
  }
  return (
    <Modal
      title={`${creating ? text.add : text.edit} ${pageTitle(resource)}`}
      description={text.descriptions[resource]}
      onClose={onClose}
      drawer={resource !== 'users'}
      wide={resource !== 'users'}
      dirty={dirty}
      busy={busy}
      persistent
    >
      <form onSubmit={(event) => void submit(event)}>
        <div className="dialog-body">
          {!creating && (
            <p className="entity-id">
              {text.id}：{entity.id}
            </p>
          )}
          {resource === 'nodes' && <p className="callout">{text.nodeProvisioningHint}</p>}
          {!creating && resource === 'sources' && <p className="callout">{text.editRunningHint}</p>}
          {sourceIdentityLocked && (
            <p id="source-identity-hint" className="callout">
              {text.sourceIdentityHint}
            </p>
          )}
          {sections.map(renderGroup)}
          {error && (
            <div ref={errorBox} className="form-error" role="alert">
              {error}
            </div>
          )}
        </div>
        <div className="dialog-footer">
          <CancelEdit busy={busy} />
          <button className="button primary" type="submit" disabled={busy}>
            {busy ? text.saving : text.save}
          </button>
        </div>
      </form>
      {review && (
        <Modal
          title={review.title}
          description="请核对本次保存的影响范围。"
          persistent
          busy={busy}
          onClose={() => setReview(undefined)}
        >
          <div className="dialog-body">
            <strong className="wrap">{review.summary}</strong>
            <p className="callout">{review.warning}</p>
            {error && (
              <p className="form-error" role="alert">
                {error}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button
              type="button"
              className="button secondary"
              autoFocus
              disabled={busy}
              onClick={() => setReview(undefined)}
            >
              返回修改
            </button>
            <button
              type="button"
              className={'button ' + (resource === 'users' ? 'primary' : 'destructive')}
              disabled={busy}
              onClick={() => void save(review.result)}
            >
              确认保存
            </button>
          </div>
        </Modal>
      )}
    </Modal>
  )
}
