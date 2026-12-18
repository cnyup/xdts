import type { Command, Metric, NodeStatus, Page, Pipeline, Snapshot } from './model'
import { compareTime } from './ordering'
import { lastAlarmEvents } from './alarm'

export function activeCommand(command: Command) {
  return ['PENDING', 'SENT', 'RUNNING'].includes(command.status.toUpperCase())
}

export function currentAlarms(snapshot: Snapshot) {
  const rules = new Set(snapshot.alarm_rules.map((rule) => rule.id))
  return [...lastAlarmEvents(snapshot.alarms).values()]
    .filter((event) => rules.has(event.rule_id) && !event.recovered)
    .sort((a, b) => compareTime(b.at, a.at))
}

export const latencyLabels = { apply: '应用延迟', queue: '队列延迟', gap: '位点差' }
export type Dimension = keyof typeof latencyLabels
export type Sample = { value: number; at: string }
export function sampleText(sample: Sample | undefined, dimension: Dimension) {
  if (!sample) return '—'
  const n = sample.value
  if (dimension === 'gap') return n.toLocaleString('zh-CN') + ' GTID'
  return n >= 1000
    ? (n / 1000).toLocaleString('zh-CN', { maximumFractionDigits: 2 }) + ' s'
    : n.toLocaleString('zh-CN') + ' ms'
}

function readMetric(samples: Partial<Record<Dimension, Sample>>, metric: Metric) {
  function set(key: Dimension, reported: boolean | undefined, value: number | undefined) {
    if (!reported || (samples[key] && compareTime(samples[key].at, metric.at) > 0)) return
    // Protobuf JSON 会省略已上报的零值。
    samples[key] = { at: metric.at, value: value ?? 0 }
  }
  set('gap', metric.has_position_gap, metric.position_gap)
  set('apply', metric.has_apply_delay, metric.apply_delay_ms)
  set('queue', metric.has_queue_delay, metric.queue_delay_ms)
}

export interface PipelineView {
  pipeline: Pipeline
  channel?: Snapshot['channels'][number]
  state: string
  message: string
  samples: Partial<Record<Dimension, Sample>>
  sync?: Command
  statuses: NodeStatus[]
  configuration: NodeStatus[]
  alarms: number
}

// 总览和管道列表共用同一批观测数据。判断采集是否运行还需查看节点上报。
export function pipelineViews(snapshot: Snapshot) {
  const channels = new Map(snapshot.channels.map((row) => [row.id, row]))
  const nodes = new Map(snapshot.nodes.map((row) => [row.id, row]))
  const views = new Map<string, PipelineView>()
  for (const pipeline of snapshot.pipelines) {
    views.set(pipeline.id, {
      pipeline,
      channel: channels.get(pipeline.channel_id),
      samples: {},
      state: 'WAITING',
      message: '',
      statuses: [],
      configuration: [],
      alarms: 0,
    })
  }
  for (const command of snapshot.commands) {
    const row = views.get(command.pipeline_id)
    if (row && command.action === 'full-sync' && (!row.sync || compareTime(command.at, row.sync.at) >= 0)) row.sync = command
  }
  for (const alarm of currentAlarms(snapshot)) {
    const row = views.get(alarm.pipeline_id)
    if (row) row.alarms++
  }
  for (const metric of snapshot.metrics) {
    const row = views.get(metric.pipeline_id)
    if (row) readMetric(row.samples, metric)
  }
  for (const status of snapshot.statuses) {
    const row = views.get(status.pipeline_id)
    if (!row) continue
    if (status.stage === 'CONFIGURATION') row.configuration.push(status)
    else if ((status.epoch ?? 0) === (row.pipeline.parameters.position_epoch ?? 0)) row.statuses.push(status)
  }
  for (const row of views.values()) {
    const { channel, sync, statuses, pipeline, configuration } = row
    const endpoints = [...(pipeline.select_nodes ?? []), ...(pipeline.load_nodes ?? [])]
    const failed = statuses.find((s) => ['ERROR', 'FAILED'].includes(s.status.toUpperCase()))
    const pending = configuration.find((status) => status.status === 'BLOCKED')
      ?? configuration.find((status) => status.status === 'DRAINING')
    if (sync && activeCommand(sync)) row.state = 'FULL_SYNC'
    else if (pending) {
      row.state = pending.status
      row.message = pending.message
    } else if (channel?.status === 'STOP') row.state = 'STOP'
    else if (failed) {
      row.state = 'ERROR'
      row.message = failed.message
    } else if (channel?.status === 'PAUSE') row.state = 'PAUSE'
    else if (endpoints.some((id) => nodes.get(id)?.status === 'OFFLINE' || nodes.get(id)?.enabled === false))
      row.state = 'OFFLINE'
    else if (
      channel?.status === 'START' &&
      statuses.some(
        (s) =>
          s.stage.toUpperCase() === 'SELECT' &&
          s.status.toUpperCase() === 'RUNNING' &&
          pipeline.select_nodes?.includes(s.node_id) &&
          nodes.get(s.node_id)?.status === 'ONLINE',
      )
    )
      row.state = 'RUNNING'
  }
  return views
}

export const needsAttention = (row: PipelineView) => row.alarms > 0 || ['BLOCKED', 'ERROR', 'OFFLINE'].includes(row.state)

export const needsReview = (row: PipelineView) =>
  needsAttention(row) || (row.sync?.status === 'FAILED' && ['STOP', 'PAUSE', 'WAITING'].includes(row.state))

export function pipelineNextAction(
  row: PipelineView,
  snapshot: Snapshot,
  readable: (page: Page) => boolean,
): { label: string; page: Page; filter?: string; view?: string } | undefined {
  const pipe = row.pipeline
  if (row.state === 'OFFLINE' && readable('nodes')) {
    const node = snapshot.nodes.find((node) =>
      (pipe.select_nodes?.includes(node.id) || pipe.load_nodes?.includes(node.id)) &&
      (node.status === 'OFFLINE' || !node.enabled),
    )
    return { label: '检查节点', page: 'nodes', filter: node?.id, view: node ? 'details' : '' }
  }
  if (row.sync?.status === 'FAILED' && needsReview(row) && readable('fullsync'))
    return { label: '查看失败的全量', page: 'fullsync', filter: pipe.id }
  if (row.alarms > 0 && readable('alarms'))
    return { label: '查看告警', page: 'alarms', filter: pipe.id, view: 'current' }
  if (needsReview(row) && readable('logs'))
    return { label: '排查异常', page: 'logs', filter: pipe.id, view: 'errors' }
  if (readable('fullsync') && (row.state === 'FULL_SYNC' ||
    (row.state === 'STOP' && !pipe.checkpoint_initialized && !row.sync)))
    return { label: row.state === 'FULL_SYNC' ? '查看全量进度' : '准备首次全量', page: 'fullsync', filter: pipe.id }
  if ((row.state === 'STOP' || row.state === 'PAUSE') && row.channel && readable('channels'))
    return { label: '查看所属通道', page: 'channels', filter: row.channel.id }
}
