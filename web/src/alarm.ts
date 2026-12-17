import { text } from './i18n'
import type { AlarmEvent, AlarmRule, Entity, NotificationReceiver, Resource, Snapshot } from './model'
import { compareText, compareTime } from './ordering'

// 一致性告警按连续异常周期计数，异常日志按关键字匹配，其余监控项按秒计时。
export const alarmMonitors = ['DELAYTIME', 'PIPELINETIMEOUT', 'POSITIONTIMEOUT', 'PROCESSTIMEOUT', 'NODEOFFLINE', 'CONSISTENCY', 'EXCEPTION'] as const
export const receiverKinds = ['DingTalk', 'Feishu', 'WeCom', 'Webhook'] as const
// 停滞阈值要大于空闲上报间隔，以免管道空闲时误报。
export const idleReportMonitors: readonly string[] = ['PIPELINETIMEOUT', 'POSITIONTIMEOUT']

// 表单预校验使用与服务端相同的取值范围。
export const alarmLimits = {
  nameBytes: 128, descriptionBytes: 1024, thresholdSeconds: 2_592_000, intervalMin: 30, intervalMax: 604_800,
  periods: 8, keywords: 32, keywordBytes: 128, receivers: 16, receiverNameBytes: 63, recoveryThresholdMax: 100, recoveryLimitMax: 20, consistencyCycles: 100,
} as const
// 自动恢复的两个参数留空时服务端使用的默认值，只用于占位和展示。
export const defaultRecoveryThreshold = 3
export const defaultRecoveryLimit = 3
// 异常关键字之外的监控项由 Manager 每 10 秒检测一次，条件连续成立达到所需次数才重启。
export const recoveryCheckSeconds = 10

export type AlarmState = 'ALARMING' | 'RECOVERED' | 'NORECORD'

const controlCharacters = /\p{Cc}/u

export function isThresholdMonitor(monitor: string): boolean {
  return monitor !== 'EXCEPTION' && alarmMonitors.some(item => item === monitor)
}

// 自动重启管道无法解决节点离线或数据差异。
export function canAutoRecover(monitor: string): boolean {
  return monitor !== 'NODEOFFLINE' && monitor !== 'CONSISTENCY'
}

export function isCycleMonitor(monitor: string): boolean {
  return monitor === 'CONSISTENCY'
}

export function thresholdUnit(monitor: string): string {
  return isCycleMonitor(monitor) ? text.cycles : text.seconds
}

export function splitList(value: string | undefined): string[] {
  return (value ?? '').split(',').map(item => item.trim()).filter(Boolean)
}

// 服务端按 UTF-8 字节数限制输入长度。
export function utf8Bytes(value: string): number {
  let bytes = 0
  for (const character of value) {
    const code = character.codePointAt(0) ?? 0
    bytes += code < 0x80 ? 1 : code < 0x800 ? 2 : code < 0x10000 ? 3 : 4
  }
  return bytes
}

export function defaultAlarmRule(): AlarmRule {
  return { id: '', pipeline_id: '', name: '', monitor_name: 'DELAYTIME', interval_seconds: 0, enabled: true, receiver: '', auto_recovery: false, description: '', match: '', periods: '' }
}

export function defaultReceiver(): NotificationReceiver {
  return { id: '', name: '', kind: 'DingTalk', url: '', secret: '', description: '', default: false }
}

// 按时间选取每条规则的最新事件，避免依赖快照顺序。
export function lastAlarmEvents(alarms: AlarmEvent[]): Map<string, AlarmEvent> {
  const latest = new Map<string, AlarmEvent>()
  for (const event of alarms) {
    const current = latest.get(event.rule_id)
    const order = current ? compareTime(event.at, current.at) || compareText(event.id, current.id) : 1
    if (order > 0) latest.set(event.rule_id, event)
  }
  return latest
}

export function ruleState(snapshot: Snapshot, ruleID: string): AlarmState {
  const event = lastAlarmEvents(snapshot.alarms).get(ruleID)
  return !event ? 'NORECORD' : event.recovered === true ? 'RECOVERED' : 'ALARMING'
}

// 规则删除后，历史事件仍在快照中，统计时需排除。
export function activeAlarmCount(snapshot: Snapshot): number {
  const latest = lastAlarmEvents(snapshot.alarms)
  return snapshot.alarm_rules.filter(rule => { const event = latest.get(rule.id); return event !== undefined && event.recovered !== true }).length
}

// ruleCondition 返回规则的触发条件：阈值带“秒”或“个周期”，异常关键字用顿号连接。
export function ruleCondition(rule: AlarmRule): string {
  if (!isThresholdMonitor(rule.monitor_name)) return splitList(rule.match).join('、') || '—'
  return rule.threshold ? `${rule.threshold} ${thresholdUnit(rule.monitor_name)}` : '—'
}

// alarmDisplay 给告警规则与通知接收人的列和详情提供展示文本。零值字段在 JSON 里可能缺失，缺失按零值展示。
// 返回 undefined 表示交给通用的展示逻辑。
export function alarmDisplay(snapshot: Snapshot, resource: Resource, entity: Entity, path: string): string | undefined {
  if (resource === 'alarm_rules') {
    const rule = entity as AlarmRule
    switch (path) {
      case 'condition': return ruleCondition(rule)
      case 'alarm_state': return text.states[ruleState(snapshot, rule.id)] ?? '—'
      case 'threshold': return rule.threshold ? `${rule.threshold} ${text.seconds}` : '—'
      case 'cycle_threshold': return rule.threshold ? `${rule.threshold} ${text.cycles}` : '—'
      case 'match': return splitList(rule.match).join('、') || '—'
      case 'interval_seconds': return rule.interval_seconds ? `${rule.interval_seconds} ${text.seconds}` : text.alarmIntervalDefault
      case 'periods': return splitList(rule.periods).join('、') || text.alarmAllDay
      case 'receiver': return splitList(rule.receiver).join('、') || text.alarmDefaultReceivers
      case 'enabled': return rule.enabled === true ? text.enabled : text.disabled
      case 'auto_recovery': return rule.auto_recovery === true ? text.enabled : text.disabled
      case 'recovery_threshold': return rule.recovery_threshold ? String(rule.recovery_threshold) : `${text.defaultValue}（${defaultRecoveryThreshold}）`
      case 'recovery_limit': return rule.recovery_limit ? String(rule.recovery_limit) : `${text.defaultValue}（${defaultRecoveryLimit}）`
    }
  }
  if (resource === 'notification_receivers') {
    const receiver = entity as NotificationReceiver
    switch (path) {
      case 'default': case 'configured': case 'signed': return receiver[path] === true ? text.yes : text.no
    }
  }
  return undefined
}

// 告警规则的表单模型：数字与列表都先以文本保存，提交时再按监控项换成请求体。
export interface AlarmRuleForm {
  id: string; name: string; pipeline_id: string; monitor_name: string; threshold: string; match: string; interval_seconds: string; periods: string
  receivers: string[]; enabled: boolean; auto_recovery: boolean; recovery_threshold: string; recovery_limit: string; description: string
}

const numberText = (value: number | undefined) => value ? String(value) : ''

export function ruleToForm(rule: AlarmRule): AlarmRuleForm {
  const monitor = rule.monitor_name || 'DELAYTIME'
  return {
    id: rule.id, name: rule.name ?? '', pipeline_id: rule.pipeline_id ?? '', monitor_name: monitor, threshold: numberText(rule.threshold), match: rule.match ?? '',
    interval_seconds: numberText(rule.interval_seconds), periods: rule.periods ?? '', receivers: splitList(rule.receiver), enabled: rule.enabled === true,
    auto_recovery: rule.auto_recovery === true && canAutoRecover(monitor), recovery_threshold: numberText(rule.recovery_threshold), recovery_limit: numberText(rule.recovery_limit), description: rule.description ?? '',
  }
}

// parseClock 与服务端一致：H:MM 或 HH:MM，只有终点可以写 24:00。返回从零点起的分钟数。
function parseClock(value: string, end: boolean): number | undefined {
  const match = /^(\d{1,2}):(\d{2})$/.exec(value.trim())
  if (!match) return undefined
  const hour = Number(match[1]), minute = Number(match[2])
  if (end && hour === 24 && minute === 0) return 24 * 60
  return hour > 23 || minute > 59 ? undefined : hour * 60 + minute
}

// validatePeriods 校验生效时段：HH:MM-HH:MM，逗号分隔，最多 8 段，起点早于终点；空表示全天。
export function validatePeriods(periods: string): string {
  const trimmed = periods.trim()
  if (!trimmed) return ''
  const parts = trimmed.split(',')
  if (parts.length > alarmLimits.periods) return text.alarmPeriodsTooMany
  for (const part of parts) {
    const piece = part.trim()
    const cut = piece.indexOf('-')
    const from = cut < 0 ? undefined : parseClock(piece.slice(0, cut), false)
    const to = cut < 0 ? undefined : parseClock(piece.slice(cut + 1), true)
    if (from === undefined || to === undefined || from >= to) return text.alarmPeriodsInvalid
  }
  return ''
}

function validateKeywords(value: string): string {
  const words = splitList(value)
  if (words.length === 0) return text.alarmMatchRequired
  if (words.length > alarmLimits.keywords) return text.alarmMatchTooMany
  if (words.some(word => utf8Bytes(word) > alarmLimits.keywordBytes || controlCharacters.test(word))) return text.alarmMatchInvalid
  return ''
}

// optionalCount 判断可留空的整数参数是否合法：留空（用默认值）或范围内的整数。
function optionalCount(value: string, max: number): boolean {
  const raw = value.trim()
  if (!raw) return true
  const count = Number(raw)
  return Number.isInteger(count) && count >= 1 && count <= max
}

// recoveryDelaySeconds 估算条件开始成立到触发重启大约要多少秒：每 10 秒检测一次，乘以所需次数；留空按默认次数，填得不合法就估算不出来。
// 只适用于按阈值判定的监控项，异常关键字按收到的错误条数计数，没有这个估算。
export function recoveryDelaySeconds(threshold: string): number | undefined {
  const raw = threshold.trim()
  if (!raw) return defaultRecoveryThreshold * recoveryCheckSeconds
  return optionalCount(raw, alarmLimits.recoveryThresholdMax) ? Number(raw) * recoveryCheckSeconds : undefined
}

export function validateRuleForm(form: AlarmRuleForm): string {
  const name = form.name.trim()
  if (!name) return `${text.name}：${text.required}`
  if (utf8Bytes(name) > alarmLimits.nameBytes || controlCharacters.test(name)) return text.alarmNameInvalid
  if (!form.pipeline_id) return `${text.pipeline}：${text.required}`
  if (!alarmMonitors.some(item => item === form.monitor_name)) return `${text.monitor}：${text.required}`
  if (isThresholdMonitor(form.monitor_name)) {
    const raw = form.threshold.trim()
    const cycles = isCycleMonitor(form.monitor_name)
    const label = cycles ? text.thresholdCycles : text.thresholdSeconds
    if (!raw) return `${label}：${text.required}`
    const threshold = Number(raw)
    if (cycles) {
      if (!Number.isInteger(threshold) || threshold < 1 || threshold > alarmLimits.consistencyCycles) return `${label}：${text.alarmCyclesInvalid}`
    } else if (!Number.isFinite(threshold) || threshold <= 0 || threshold > alarmLimits.thresholdSeconds) return `${label}：${text.alarmThresholdInvalid}`
  } else {
    const error = validateKeywords(form.match)
    if (error) return error
  }
  const interval = form.interval_seconds.trim()
  if (interval) {
    const seconds = Number(interval)
    if (!Number.isInteger(seconds) || seconds !== 0 && (seconds < alarmLimits.intervalMin || seconds > alarmLimits.intervalMax)) return `${text.interval}：${text.alarmIntervalInvalid}`
  }
  const periods = validatePeriods(form.periods)
  if (periods) return periods
  if (form.receivers.length > alarmLimits.receivers) return text.alarmReceiversTooMany
  if (utf8Bytes(form.description.trim()) > alarmLimits.descriptionBytes) return text.alarmDescriptionTooLong
  if (form.auto_recovery) {
    if (!canAutoRecover(form.monitor_name)) return text.alarmRecoveryUnsupported
    if (!optionalCount(form.recovery_threshold, alarmLimits.recoveryThresholdMax)) return `${text.recoveryThreshold}：${text.invalidNumber}`
    if (!optionalCount(form.recovery_limit, alarmLimits.recoveryLimitMax)) return `${text.recoveryLimit}：${text.invalidNumber}`
  }
  return ''
}

// ruleFromForm 生成提交给服务端的规则。服务端按字段整体替换、并拒绝未知字段，所以只发该监控项用得上的字段：
// 阈值与关键字互斥；自动恢复的两个参数只在勾选了自动恢复时才发；节点离线不会带自动恢复。
export function ruleFromForm(form: AlarmRuleForm): AlarmRule {
  const rule: AlarmRule = {
    id: form.id, pipeline_id: form.pipeline_id, name: form.name.trim(), monitor_name: form.monitor_name, enabled: form.enabled,
    receiver: form.receivers.join(','), auto_recovery: false, description: form.description.trim(),
    periods: splitList(form.periods).map(part => part.replaceAll(' ', '')).join(','),
  }
  if (isThresholdMonitor(form.monitor_name)) rule.threshold = Number(form.threshold)
  else rule.match = splitList(form.match).join(',')
  if (form.interval_seconds.trim()) rule.interval_seconds = Number(form.interval_seconds)
  if (form.auto_recovery && canAutoRecover(form.monitor_name)) {
    rule.auto_recovery = true
    if (form.recovery_threshold.trim()) rule.recovery_threshold = Number(form.recovery_threshold)
    if (form.recovery_limit.trim()) rule.recovery_limit = Number(form.recovery_limit)
  }
  return rule
}

// 通知接收人的表单模型：url 与 secret 只写不读，编辑时总是从空开始。
export interface ReceiverForm { id: string; name: string; kind: string; url: string; secret: string; description: string; default: boolean }

export function receiverToForm(receiver: NotificationReceiver): ReceiverForm {
  return { id: receiver.id, name: receiver.name ?? '', kind: receiver.kind || 'DingTalk', url: '', secret: '', description: receiver.description ?? '', default: receiver.default === true }
}

// validReceiverName 与服务端一致：小写字母、数字和连字符，首尾是字母或数字，最多 63 字节。
export function validReceiverName(name: string): boolean {
  return /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(name)
}

// credentialsKept 判断一次保存能否沿用原来的地址与密钥：只有名称和类型都没变才行。
export function credentialsKept(form: ReceiverForm, original: NotificationReceiver | undefined): boolean {
  return original !== undefined && original.name === form.name && original.kind === form.kind
}

// validateReceiverForm 返回第一条校验错误。新建必须给地址；编辑时留空表示保持原值，但改了名称或类型就必须重新填写。
// 机器人地址要不要是平台官方的 https 地址由服务端校验，这里只做必填。
export function validateReceiverForm(form: ReceiverForm, original: NotificationReceiver | undefined): string {
  if (!validReceiverName(form.name)) return text.receiverNameInvalid
  if (!receiverKinds.some(item => item === form.kind)) return `${text.type}：${text.required}`
  if (!form.url.trim() && !credentialsKept(form, original)) return `${text.receiverURL}：${text.required}`
  if (utf8Bytes(form.description.trim()) > alarmLimits.descriptionBytes) return text.alarmDescriptionTooLong
  return ''
}

// 编辑时省略空地址和空密钥，让服务端按接收人身份决定是否沿用。
export function receiverFromForm(form: ReceiverForm): NotificationReceiver {
  const receiver: NotificationReceiver = { id: form.id, name: form.name, kind: form.kind, description: form.description.trim(), default: form.default }
  if (form.url.trim()) receiver.url = form.url.trim()
  if (form.secret) receiver.secret = form.secret
  return receiver
}
