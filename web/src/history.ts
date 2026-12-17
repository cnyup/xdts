import { useEffect, useRef, useState } from 'react'
import { errorMessage, request } from './api'
import type { MetricPoint } from './model'
import type { ResolvedTimeRange } from './timeRange'

export type HistoryKind = 'logs' | 'metrics' | 'commands' | 'audit' | 'alarms'

export interface HistoryFilters { batch_id?: string; etl_stage?: string; node_id?: string; pipeline_id?: string; level?: string; status?: string; search?: string }
export interface HistoryMetricSummary { series: MetricPoint[] }
export interface HistoryPage<T> { items: T[]; total: number; summary?: HistoryMetricSummary; next_cursor?: string; watermark?: string }
interface HistoryOptions { signal?: AbortSignal; watermark?: string; cursor?: string; summary_only?: boolean; skip_summary?: boolean }

export function queryHistory<T>(kind: HistoryKind, range: ResolvedTimeRange, filters: HistoryFilters, limit: number, offset: number, { signal, ...options }: HistoryOptions = {}): Promise<HistoryPage<T>> {
  const body: Record<string, unknown> = { limit, offset, ...options }
  if (range.from) body.from = range.from
  if (range.to) body.to = range.to
  for (const [key, value] of Object.entries(filters)) if (value) body[key] = value
  return request<HistoryPage<T>>(`/${kind}/query`, 'POST', body, { signal })
}

export interface HistoryResult<T> {
  enabled: boolean
  rows: T[]
  total: number
  summary?: HistoryMetricSummary
  range: ResolvedTimeRange
  loading: boolean
  error: string
  page: number
  size: number
  onPage: (page: number) => void
  onSize: (size: number) => void
}

// 离开首页时锁定实际显示的时间范围和首屏水位。各页的游标按页保存，便于往回翻页。
interface HistoryWindow {
  range: ResolvedTimeRange
  watermark?: string
  cursors: Record<number, string>
  summary?: HistoryMetricSummary
  total: number
}

interface Pagination { key: string; page: number; size: number; window?: HistoryWindow }
interface Result<T> { key: string; rows: T[]; window?: HistoryWindow; loading: boolean; error: string }

export function useHistoryQuery<T>(kind: HistoryKind, enabled: boolean, range: ResolvedTimeRange, filters: HistoryFilters, refreshVersion: number): HistoryResult<T> {
  const runnable = enabled && !range.error
  const key = JSON.stringify([kind, runnable, range.key, filters, refreshVersion])
  const [state, setState] = useState<Pagination>({ key, page: 0, size: 20 })
  if (state.key !== key) setState({ key, page: 0, size: state.size })
  const { page, size, window: fixed } = state
  const queryKey = JSON.stringify([key, page, size])
  const [result, setResult] = useState<Result<T>>({ key: '', rows: [], loading: false, error: '' })
  const schedule = useRef<(range: ResolvedTimeRange) => void>(null)
  useEffect(() => {
    if (!runnable) return
    const controller = new AbortController()
    const { signal } = controller
    let queued: ResolvedTimeRange | undefined
    let running = false
    let timer: number | undefined
    async function load() {
      timer = undefined
      if (!queued || signal.aborted || document.hidden) return
      const requested = queued
      queued = undefined
      running = true
      setResult(previous => previous.key === queryKey ? { ...previous, loading: true, error: '' } : { key: queryKey, rows: [], loading: true, error: '' })
      try {
        const data = await queryHistory<T>(kind, requested, filters, size, page * size, {
          signal, cursor: fixed?.cursors[page], watermark: fixed?.watermark,
          skip_summary: fixed?.summary ? true : undefined,
        })
        if (signal.aborted) return
        const cursors = { ...fixed?.cursors }
        if (data.next_cursor) cursors[page + 1] = data.next_cursor
        const received = { range: requested, watermark: fixed?.watermark ?? data.watermark, total: data.total, summary: fixed?.summary ?? data.summary, cursors }
        setResult({ key: queryKey, window: received, rows: data.items ?? [], loading: false, error: '' })
      } catch (error) {
        if (!signal.aborted) setResult(previous => ({ ...previous, loading: false, error: errorMessage(error) }))
      } finally {
        running = false
        start()
      }
    }
    // 同一次筛选的快照刷新只覆盖待查询的窗口，让较慢的在途查询有机会完成。
    function start() {
      if (queued && !running && timer === undefined && !signal.aborted && !document.hidden) timer = window.setTimeout(load, 300)
    }
    schedule.current = next => { queued = next; start() }
    document.addEventListener('visibilitychange', start)
    return () => {
      document.removeEventListener('visibilitychange', start)
      schedule.current = null
      window.clearTimeout(timer)
      controller.abort()
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps -- queryKey 已包含 filters 的值，按值比较可避免对象重建时中止请求。
  }, [queryKey, runnable, kind, page, size, fixed])
  const requested = fixed?.range ?? range
  useEffect(() => {
    schedule.current?.(requested)
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 只按窗口和筛选值重新安排请求。
  }, [queryKey, requested.from, requested.to])

  const current = runnable && result.key === queryKey ? result : undefined
  const displayed = current?.window ?? fixed
  return {
    enabled, rows: current?.rows ?? [], total: displayed?.total ?? 0, range: displayed?.range ?? range,
    summary: displayed?.summary, loading: runnable && (current?.loading ?? true), error: current?.error ?? '', page, size,
    onPage: next => setState({ key, page: next, size, window: next > 0 ? displayed : undefined }),
    onSize: next => setState({ key, page: 0, size: next }),
  }
}
