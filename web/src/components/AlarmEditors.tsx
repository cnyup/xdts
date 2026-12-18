import { useRef, useState } from 'react'
import type { FormEvent, PropsWithChildren } from 'react'
import { alarmLimits, alarmMonitors, canAutoRecover, credentialsKept, defaultRecoveryLimit, defaultRecoveryThreshold, idleReportMonitors, isCycleMonitor, isThresholdMonitor, receiverFromForm, receiverKinds, receiverToForm, recoveryDelaySeconds, ruleFromForm, ruleToForm, validateReceiverForm, validateRuleForm } from '../alarm'
import type { AlarmRuleForm, ReceiverForm } from '../alarm'
import { text, pageTitle } from '../i18n'
import type { AlarmRule, NotificationReceiver } from '../model'
import { referenceLabel } from '../schema'
import { useConsole } from '../store'
import { CancelEdit, Modal } from './UI'

// FormField 沿用通用编辑器里字段的结构：标签、输入、提示。
// group 表示这一项是一组控件（例如接收人的多选），标签不指向某个控件，由控件组自己的 aria-label 命名。
function FormField({ id, label, required, hint, wide, group, children }: PropsWithChildren<{ id: string; label: string; required?: boolean; hint?: string; wide?: boolean; group?: boolean }>) {
  return <div className={`form-field${wide ? ' full-width' : ''}`}><label htmlFor={group ? undefined : id}>{label}{required && <span className="required"> *</span>}</label>{children}{hint && <small id={`${id}-hint`}>{hint}</small>}</div>
}

function ToggleField({ id, label, hint, checked, disabled, onChange }: { id: string; label: string; hint?: string; checked: boolean; disabled: boolean; onChange: (checked: boolean) => void }) {
  return <div className="form-field"><label className="toggle-row"><input id={id} type="checkbox" checked={checked} disabled={disabled} aria-describedby={hint ? `${id}-hint` : undefined} onChange={event => onChange(event.target.checked)} /><span>{label}</span></label>{hint && <small id={`${id}-hint`}>{hint}</small>}</div>
}

// ReceiverSelector 多选通知接收人。选中的名字按接收人列表的顺序排列；规则里已经不存在的名字也列出来，避免保存时悄悄丢掉。
function ReceiverSelector({ id, receivers, selected, disabled, onChange }: { id: string; receivers: NotificationReceiver[]; selected: string[]; disabled: boolean; onChange: (selected: string[]) => void }) {
  const known = new Set(receivers.map(receiver => receiver.name))
  const missing = selected.filter(name => !known.has(name))
  const order = [...receivers.map(receiver => receiver.name), ...missing]
  const toggle = (name: string, checked: boolean) => {
    const next = new Set(selected)
    if (checked) next.add(name); else next.delete(name)
    onChange(order.filter(item => next.has(item)))
  }
  return <div id={id} className="receiver-options" role="group" aria-label={text.alarmReceivers} aria-describedby={`${id}-hint`}>
    {receivers.length === 0 && missing.length === 0 && <p className="callout">{text.alarmReceiversEmpty}</p>}
    {receivers.map(receiver => {
      const checked = selected.includes(receiver.name)
      return <label className={`receiver-option${checked ? ' is-selected' : ''}`} key={receiver.id}>
        <input type="checkbox" aria-label={receiver.name} checked={checked} disabled={disabled} onChange={event => toggle(receiver.name, event.target.checked)} />
        <span>{receiver.name}</span><span className="receiver-kind">{text.options[receiver.kind] ?? receiver.kind}{receiver.default === true ? ` · ${text.receiverDefault}` : ''}</span>
      </label>
    })}
    {missing.map(name => <label className="receiver-option is-selected is-missing" key={name}>
      <input type="checkbox" aria-label={name} checked disabled={disabled} onChange={event => toggle(name, event.target.checked)} />
      <span>{name}</span><span className="receiver-kind">{text.alarmReceiverMissing}</span>
    </label>)}
  </div>
}

// AlarmRuleEditor 编辑告警规则：阈值与异常关键字互斥，自动恢复的参数随勾选出现，节点离线不能勾选自动恢复。
export function AlarmRuleEditor({ rule, creating, onClose }: { rule: AlarmRule; creating: boolean; onClose: () => void }) {
  const [form, setForm] = useState(() => {
    const initial = ruleToForm(rule)
    const [only, ...others] = useConsole.getState().snapshot.pipelines
    return creating && only && !others.length && !initial.pipeline_id ? { ...initial, pipeline_id: only.id } : initial
  })
  const [initial]=useState(form)
  const [error, setError] = useState('')
  const delivery = useRef<HTMLDetailsElement>(null)
  const advanced = useRef<HTMLDetailsElement>(null)
  const [revision] = useState(() => useConsole.getState().snapshot.revision)
  const busy = useConsole(state => state.busy)
  const snapshot = useConsole(state => state.snapshot)
  const mutate = useConsole(state => state.mutate)
  const thresholded = isThresholdMonitor(form.monitor_name)
  const cycles = isCycleMonitor(form.monitor_name)
  const recoverable = canAutoRecover(form.monitor_name)
  // 异常关键字按收到的错误条数计数；其余监控项每 10 秒检测一次，可以估算条件成立多久后重启。
  const delay = thresholded ? recoveryDelaySeconds(form.recovery_threshold) : undefined
  const recoveryCountHint = !thresholded ? text.recoveryThresholdErrorHint : delay === undefined ? text.recoveryThresholdHint : `${text.recoveryThresholdHint}${text.recoveryDelayBefore} ${delay} ${text.seconds}${text.recoveryDelayAfter}`
  const set = <K extends keyof AlarmRuleForm>(key: K, value: AlarmRuleForm[K]) => setForm(current => ({ ...current, [key]: value }))
  // 换成节点离线时自动恢复随之取消：服务端对节点离线的自动恢复会拒绝。
  const changeMonitor = (monitor: string) => setForm(current => ({ ...current, monitor_name: monitor, auto_recovery: current.auto_recovery && canAutoRecover(monitor) }))
  const pipelines = snapshot.pipelines.map(pipeline => ({ value: pipeline.id, label: referenceLabel(snapshot, 'pipelines', pipeline.id) }))
  if (form.pipeline_id && !pipelines.some(item => item.value === form.pipeline_id)) pipelines.push({ value: form.pipeline_id, label: form.pipeline_id })
  const monitorLabel = text.options[form.monitor_name] ?? form.monitor_name
  const names = new Set(snapshot.alarm_rules.filter(item => item.pipeline_id === form.pipeline_id).map(item => item.name))
  let suggestedName = monitorLabel
  for (let count = 2; names.has(suggestedName); count++) suggestedName = monitorLabel + ' ' + count
  const hasDefaultRecipient = snapshot.notification_receivers.some(receiver => receiver.default)

  async function submit(event: FormEvent) {
    event.preventDefault()
    const proposed = creating && !form.name.trim() ? { ...form, name: suggestedName } : form
    const invalid = validateRuleForm(proposed)
    if (invalid) {
      if (invalid === text.alarmReceiversTooMany && delivery.current) delivery.current.open = true
      if (advanced.current && (invalid === text.alarmNameInvalid || invalid === text.alarmDescriptionTooLong ||
        invalid === text.alarmPeriodsInvalid || invalid === text.alarmPeriodsTooMany ||
        invalid === text.alarmRecoveryUnsupported || [text.interval, text.recoveryThreshold, text.recoveryLimit].some(label => invalid.startsWith(label)))) {
        advanced.current.open = true
      }
      setError(invalid)
      return
    }
    setError('')
    if (await mutate('alarm_rules', ruleFromForm(proposed), creating, revision)) onClose()
    else setError(useConsole.getState().error)
  }

  const nameField = <FormField id="alarm-rule-name" label={text.name} required={!creating} hint={creating ? '留空时按照告警条件自动命名。' : undefined}>
    <input id="alarm-rule-name" required={!creating} disabled={busy} autoComplete="off" value={form.name} placeholder={creating ? suggestedName : undefined} onChange={event => set('name', event.target.value)} />
  </FormField>
  return <Modal title={`${creating ? text.add : text.edit} ${pageTitle('alarm_rules')}`} description="选择管道和触发条件，再检查通知接收人。" onClose={onClose} dirty={initial!==form} busy={busy} drawer wide persistent><form noValidate onSubmit={event => void submit(event)}>
    <div className="dialog-body">{!creating && <p className="entity-id">{text.id}：{rule.id}</p>}
      <fieldset><legend>触发条件</legend><div className="form-grid">
        {!creating && nameField}
        <FormField id="alarm-rule-pipeline" label={text.pipeline} required><select id="alarm-rule-pipeline" required disabled={busy} value={form.pipeline_id} onChange={event => set('pipeline_id', event.target.value)}><option value="">—</option>{pipelines.map(item => <option key={item.value} value={item.value}>{item.label}</option>)}</select></FormField>
        <FormField id="alarm-rule-monitor" label={text.monitor} required><select id="alarm-rule-monitor" required disabled={busy} value={form.monitor_name} onChange={event => changeMonitor(event.target.value)}>{alarmMonitors.map(monitor => <option key={monitor} value={monitor}>{text.options[monitor] ?? monitor}</option>)}</select></FormField>
        {thresholded
          ? <FormField id="alarm-rule-threshold" label={cycles ? text.thresholdCycles : text.thresholdSeconds} required hint={cycles ? text.alarmCyclesHint : idleReportMonitors.includes(form.monitor_name) ? `${text.alarmThresholdHint}${text.alarmIdleHint}` : text.alarmThresholdHint}><input id="alarm-rule-threshold" type="number" step={cycles ? 1 : 'any'} min={cycles ? 1 : 0} max={cycles ? alarmLimits.consistencyCycles : undefined} required disabled={busy} aria-describedby="alarm-rule-threshold-hint" value={form.threshold} onChange={event => set('threshold', event.target.value)} /></FormField>
          : <FormField id="alarm-rule-match" label={text.alarmMatch} required wide hint={text.alarmMatchHint}><textarea id="alarm-rule-match" rows={3} required disabled={busy} spellCheck={false} aria-describedby="alarm-rule-match-hint" value={form.match} onChange={event => set('match', event.target.value)} /></FormField>}
        <ToggleField id="alarm-rule-enabled" label={text.enabled} checked={form.enabled} disabled={busy} onChange={checked => set('enabled', checked)} />
      </div></fieldset>
      {!form.receivers.length && !hasDefaultRecipient && <p className="callout">未指定通知接收人。触发后可在告警记录中查看。</p>}
      <details className="config-fold" ref={delivery}>
        <summary>{text.alarmReceivers} · {form.receivers.length ? '已选 ' + form.receivers.length + ' 个' : hasDefaultRecipient ? '使用默认接收人' : '未指定'}</summary>
        <div className="form-grid">
        <FormField id="alarm-rule-receivers" label={text.alarmReceivers} wide group hint={text.alarmReceiversHint}><ReceiverSelector id="alarm-rule-receivers" receivers={snapshot.notification_receivers} selected={form.receivers} disabled={busy} onChange={receivers => set('receivers', receivers)} /></FormField>
        </div>
      </details>
      <details className="config-fold" ref={advanced}>
        <summary>高级设置{form.auto_recovery ? ' · 自动重启已启用' : ''}</summary>
        <div className="form-grid">
        {creating && nameField}
        <FormField id="alarm-rule-interval" label={text.interval} hint={text.alarmIntervalHint}><input id="alarm-rule-interval" type="number" step={1} min={0} max={604800} disabled={busy} aria-describedby="alarm-rule-interval-hint" placeholder="1800" value={form.interval_seconds} onChange={event => set('interval_seconds', event.target.value)} /></FormField>
        <FormField id="alarm-rule-periods" label={text.alarmPeriods} hint={text.alarmPeriodsHint}><input id="alarm-rule-periods" disabled={busy} autoComplete="off" spellCheck={false} aria-describedby="alarm-rule-periods-hint" placeholder="08:00-12:00,14:00-24:00" value={form.periods} onChange={event => set('periods', event.target.value)} /></FormField>
        <FormField id="alarm-rule-description" label={text.description} wide><textarea id="alarm-rule-description" rows={3} disabled={busy} value={form.description} onChange={event => set('description', event.target.value)} /></FormField>
        <div className="full-width"><ToggleField id="alarm-rule-recovery" label="告警持续时自动重启管道" hint={recoverable ? text.alarmRecoveryHint : text.alarmRecoveryUnsupported} checked={form.auto_recovery} disabled={busy || !recoverable} onChange={checked => set('auto_recovery', checked)} /></div>
        {form.auto_recovery && recoverable && <>
          <FormField id="alarm-rule-recovery-threshold" label={text.recoveryThreshold} hint={recoveryCountHint}><input id="alarm-rule-recovery-threshold" type="number" step={1} min={1} max={100} disabled={busy} aria-describedby="alarm-rule-recovery-threshold-hint" placeholder={String(defaultRecoveryThreshold)} value={form.recovery_threshold} onChange={event => set('recovery_threshold', event.target.value)} /></FormField>
          <FormField id="alarm-rule-recovery-limit" label={text.recoveryLimit} hint={text.recoveryLimitHint}><input id="alarm-rule-recovery-limit" type="number" step={1} min={1} max={20} disabled={busy} aria-describedby="alarm-rule-recovery-limit-hint" placeholder={String(defaultRecoveryLimit)} value={form.recovery_limit} onChange={event => set('recovery_limit', event.target.value)} /></FormField>
        </>}
        </div>
      </details>
      {error && <div className="form-error" role="alert">{error}</div>}</div>
    <div className="dialog-footer"><CancelEdit busy={busy}/><button className="button primary" type="submit" disabled={busy}>{busy ? text.saving : text.save}</button></div>
  </form></Modal>
}

// ReceiverEditor 编辑通知接收人：地址和密钥只写不读，编辑时留空保持不变，但改了名称或类型就必须重新填写地址。
export function ReceiverEditor({ receiver, creating, onClose }: { receiver: NotificationReceiver; creating: boolean; onClose: () => void }) {
  const [form, setForm] = useState(() => receiverToForm(receiver))
  const [initial]=useState(form)
  const [error, setError] = useState('')
  const advanced = useRef<HTMLDetailsElement>(null)
  const [revision] = useState(() => useConsole.getState().snapshot.revision)
  const busy = useConsole(state => state.busy)
  const mutate = useConsole(state => state.mutate)
  const set = <K extends keyof ReceiverForm>(key: K, value: ReceiverForm[K]) => setForm(current => ({ ...current, [key]: value }))
  const original = creating ? undefined : receiver
  const renewed = !creating && !credentialsKept(form, original)
  const status = (configured: boolean | undefined) => creating ? '' : `${configured === true ? text.currentConfigured : text.currentNotConfigured}`
  const urlHint = [status(receiver.configured), text.receiverURLHint, creating ? '' : text.notificationCredentialsHint].filter(Boolean).join('')
  const secretHint = [status(receiver.signed), text.receiverSecretHint, creating ? '' : text.notificationCredentialsHint].filter(Boolean).join('')

  async function submit(event: FormEvent) {
    event.preventDefault()
    const invalid = validateReceiverForm(form, original)
    if (invalid) {
      if (invalid === text.alarmDescriptionTooLong && advanced.current) advanced.current.open = true
      setError(invalid)
      return
    }
    setError('')
    if (await mutate('notification_receivers', receiverFromForm(form), creating, revision)) onClose()
    else setError(useConsole.getState().error)
  }

  return <Modal title={`${creating ? text.add : text.edit} ${pageTitle('notification_receivers')}`} description="选择通知平台，并填入机器人或 Webhook 的地址。" onClose={onClose} dirty={initial!==form} busy={busy} drawer wide persistent><form noValidate onSubmit={event => void submit(event)}>
    <div className="dialog-body">{!creating && <p className="entity-id">{text.id}：{receiver.id}</p>}
      <fieldset><legend>{text.basic}</legend><div className="form-grid">
        <FormField id="receiver-name" label={text.name} required hint={text.notificationNameHint}><input id="receiver-name" required disabled={busy} autoComplete="off" spellCheck={false} aria-describedby="receiver-name-hint" value={form.name} onChange={event => set('name', event.target.value)} /></FormField>
        <FormField id="receiver-kind" label={text.type} required><select id="receiver-kind" required disabled={busy} value={form.kind} onChange={event => set('kind', event.target.value)}>{receiverKinds.map(kind => <option key={kind} value={kind}>{text.options[kind] ?? kind}</option>)}</select></FormField>
        <FormField id="receiver-url" label={text.receiverURL} required={creating || renewed} wide hint={urlHint}><input id="receiver-url" type="password" autoComplete="new-password" disabled={busy} aria-describedby="receiver-url-hint" value={form.url} onChange={event => set('url', event.target.value)} /></FormField>
        <ToggleField id="receiver-default" label={text.receiverDefault} hint={text.receiverDefaultHint} checked={form.default} disabled={busy} onChange={checked => set('default', checked)} />
      </div></fieldset>
      <details className="config-fold" ref={advanced}>
        <summary>签名密钥与说明</summary>
        <div className="form-grid">
          <FormField id="receiver-secret" label={text.receiverSecret} wide hint={secretHint}><input id="receiver-secret" type="password" autoComplete="new-password" disabled={busy} aria-describedby="receiver-secret-hint" value={form.secret} onChange={event => set('secret', event.target.value)} /></FormField>
          <FormField id="receiver-description" label={text.description} wide><textarea id="receiver-description" rows={3} disabled={busy} value={form.description} onChange={event => set('description', event.target.value)} /></FormField>
        </div>
      </details>
      {error && <div className="form-error" role="alert">{error}</div>}</div>
    <div className="dialog-footer"><CancelEdit busy={busy}/><button className="button primary" type="submit" disabled={busy}>{busy ? text.saving : text.save}</button></div>
  </form></Modal>
}
