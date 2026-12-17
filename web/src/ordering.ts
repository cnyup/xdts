import type { MetricPoint, NodeStatus } from './model'

export function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0
}

export function compareTime(left: string, right: string): number {
  const leftTime = Date.parse(left), rightTime = Date.parse(right)
  if (Number.isFinite(leftTime) && Number.isFinite(rightTime)) {
    if (leftTime !== rightTime) return leftTime - rightTime
    // Go 时间戳可精确到纳秒，Date.parse 只保留毫秒。
    const fraction = (value: string) => (/\.(\d+)(?:Z|[+-]\d{2}:\d{2})$/.exec(value)?.[1] ?? '').padEnd(9, '0')
    return compareText(fraction(left), fraction(right))
  }
  return compareText(left, right)
}

export function byID<T extends { id: string }>(values: T[]): T[] {
  return values.toSorted((left, right) => compareText(left.id, right.id))
}

export function byTime<T extends { id: string; at: string }>(values: T[]): T[] {
  return values.toSorted((left, right) => compareTime(left.at, right.at) || compareText(left.id, right.id))
}

export function statusKey(status: NodeStatus): string {
  return JSON.stringify([status.node_id, status.pipeline_id, status.stage])
}

export function compareStatus(left: NodeStatus, right: NodeStatus): number {
  const stages = ['SELECT', 'EXTRACT', 'TRANSFORM', 'LOAD', 'PIPELINE']
  return compareText(left.node_id, right.node_id) || compareText(left.pipeline_id, right.pipeline_id) || stages.indexOf(left.stage) - stages.indexOf(right.stage) || compareText(left.stage, right.stage)
}

export function metricKey(metric: MetricPoint): string {
  return JSON.stringify([metric.node_id, metric.pipeline_id, metric.stage ?? '', metric.at])
}

export function compareMetric(left: MetricPoint, right: MetricPoint): number {
  return compareTime(left.at, right.at) || compareText(metricKey(left), metricKey(right))
}

