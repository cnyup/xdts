import { useEffect, useMemo, useRef, useState } from 'react'
import type { ReactNode } from 'react'
import { FilterSelect, ResetFilters, SearchField } from './Filters'
import { useVisibleInterval } from '../useVisibleInterval'
import { text } from '../i18n'
import { useConsole } from '../store'
import type { Metric, MetricPoint, Snapshot } from '../model'
import { DataTable, Empty, Pagination } from './UI'
import { formatDate, formatNumber } from '../format'
import type { TableColumn } from './UI'
import { compareMetric, metricKey } from '../ordering'
import { useHistoryQuery } from '../history'
import type { HistoryResult } from '../history'
import { useTimeRange } from '../timeRange'
import type { ResolvedTimeRange, TimeRangeControl } from '../timeRange'
import { TimeRangeFields } from './TimeRangeFields'
import { DiagnosticContext } from './DiagnosticContext'
import { syncStageName, traceStages } from '../diagnostics'
import { latencyLabels, pipelineViews, sampleText } from '../operations'
import type { Dimension } from '../operations'

// 未指定时间范围（概览页）时，图表固定显示最近 30 分钟。
const overviewWindow = 30 * 60_000

// 每个时间段保留极大、极小值，同时保留首尾点及实际采样时间供悬浮查看。
function sample(metrics: MetricPoint[], width: number) {
  const bins = Math.max(1, Math.floor(width / 10))
  if (metrics.length <= 2 * bins + 2) return metrics
  const points = [metrics[0]!]
  for (let i = 0; i < bins; i++) {
    const left = 1 + Math.floor((i * (metrics.length - 2)) / bins)
    const right = 1 + Math.floor(((i + 1) * (metrics.length - 2)) / bins)
    let low = left,
      high = left
    for (let j = left + 1; j < right; j++) {
      if (metrics[j]!.loaded < metrics[low]!.loaded) low = j
      if (metrics[j]!.loaded > metrics[high]!.loaded) high = j
    }
    points.push(metrics[Math.min(low, high)]!)
    if (low !== high) points.push(metrics[Math.max(low, high)]!)
  }
  points.push(metrics.at(-1)!)
  return points
}

export function MetricChart({
  metrics,
  range,
  compact,
}: {
  metrics: MetricPoint[]
  range?: ResolvedTimeRange
  compact?: boolean
}) {
  const plotRef = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(680)
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const element = plotRef.current
    if (!element) return
    const measure = () => {
      const measured = element.getBoundingClientRect().width
      if (measured > 0) setWidth(measured)
    }
    measure()
    if (typeof ResizeObserver === 'undefined') {
      window.addEventListener('resize', measure)
      return () => window.removeEventListener('resize', measure)
    }
    const observer = new ResizeObserver((entries) => {
      const measured = entries[0]?.contentRect.width
      if (measured && measured > 0) setWidth(measured)
    })
    observer.observe(element)
    return () => observer.disconnect()
  }, [])
  useVisibleInterval(() => setNow(Date.now()), 5000, !(range?.active && range.to))
  const sorted = metrics
    .filter(
      (metric) =>
        (!metric.stage || metric.stage.toLowerCase() === 'load') &&
        Number.isFinite(Date.parse(metric.at)) &&
        Number.isFinite(metric.loaded),
    )
    .toSorted(compareMetric)
  // 无范围（概览）时终点按分钟取整，横轴每分钟才前进一格，避免每次刷新都整体漂移。
  const floating = !(range?.active && (range.from || range.to))
  const end = range?.active && range.to ? Date.parse(range.to) : floating ? Math.ceil(now / 60_000) * 60_000 : now
  const start = range?.active && range.from ? Date.parse(range.from) : end - overviewWindow
  const validRange = !range?.error && Number.isFinite(start) && Number.isFinite(end) && start < end
  // 汇总点已由服务端按查询窗口筛选。图表按返回的范围绘制，边界点裁切到图内。
  const visible = !validRange
    ? []
    : range?.active
      ? sorted
      : sorted.filter((metric) => Date.parse(metric.at) >= start && Date.parse(metric.at) <= end)
  const peak = visible.reduce((max, metric) => Math.max(max, metric.loaded), 1)
  const unit = Math.max(1, 10 ** Math.floor(Math.log10(peak / 4)))
  const max = Math.ceil(peak / 4 / unit) * unit * 4
  const height = compact ? 196 : 220,
    left = Math.min(width * 0.3, Math.max(42, formatNumber(Math.round(max)).length * 6.5 + 10)),
    right = width - 18,
    bottom = height - 35,
    top = 16
  const x = (instant: number) => left + (Math.max(0, Math.min(end, instant) - start) / (end - start)) * (right - left)
  const y = (loaded: number) => bottom - (loaded / max) * (bottom - top)
  const tickCount = Math.max(2, Math.floor((right - left) / 130) + 1)
  // 概览窗口的刻度对齐整 5 分钟，随窗口平移时刻度文字不变。
  const ticks = floating
    ? Array.from(
        { length: Math.floor(overviewWindow / 300_000) + 1 },
        (_, index) => Math.ceil(start / 300_000) * 300_000 + index * 300_000,
      ).filter((instant) => instant <= end)
    : Array.from({ length: tickCount }, (_, index) => start + ((end - start) * index) / (tickCount - 1))
  const timeFormat = new Intl.DateTimeFormat('zh-CN', {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  })
  const timeZone = timeFormat.resolvedOptions().timeZone
  const snapshot = useConsole((state) => state.snapshot)
  const nodeNames = new Map(snapshot.nodes.map((node) => [node.id, node.name]))
  const pipelineNames = new Map(snapshot.pipelines.map((pipeline) => [pipeline.id, pipeline.name]))
  const streams = new Map<string, MetricPoint[]>()
  for (const metric of visible) {
    const key = JSON.stringify([metric.node_id, metric.pipeline_id])
    const stream = streams.get(key)
    if (stream) stream.push(metric)
    else streams.set(key, [metric])
  }
  const series = [...streams].map(([key, samples], index) => ({
    key,
    label:
      [
        nodeNames.get(samples[0]!.node_id) || samples[0]!.node_id,
        pipelineNames.get(samples[0]!.pipeline_id) || samples[0]!.pipeline_id,
      ]
        .filter(Boolean)
        .join(' / ') || text.loaded,
    color: ['var(--chart-1)', 'var(--chart-2)', 'var(--chart-3)', 'var(--chart-4)'][index % 4],
    points: sample(samples, right - left).map((metric) => ({
      x: x(Date.parse(metric.at)),
      y: y(metric.loaded),
      metric,
    })),
  }))
  const hasTrend = validRange && visible.length > 0
  return (
    <div className="metric-chart">
      <div className="metric-chart-plot" ref={plotRef}>
        {hasTrend ? (
          <svg
            viewBox={`0 0 ${width} ${height}`}
            data-start={new Date(start).toISOString()}
            data-end={new Date(end).toISOString()}
            role="img"
            aria-label={text.throughputTrend}
          >
            {[0, 0.25, 0.5, 0.75, 1].map((ratio) => (
              <g key={ratio}>
                <line
                  x1={left}
                  x2={right}
                  y1={y(max * ratio)}
                  y2={y(max * ratio)}
                  stroke="var(--line)"
                  strokeDasharray="4 4"
                />
                <text x={left - 10} y={y(max * ratio) + 4} textAnchor="end" fill="var(--muted)" fontSize={11}>
                  {formatNumber(Math.round(max * ratio))}
                </text>
              </g>
            ))}
            {series.map((stream) => (
              <g key={stream.key}>
                {compact && (
                  <>
                    <defs>
                      <linearGradient id="throughput" x1="0" y1="0" x2="0" y2="1">
                        <stop stopColor={stream.color} stopOpacity=".22" />
                        <stop offset="1" stopColor={stream.color} stopOpacity=".015" />
                      </linearGradient>
                    </defs>
                    <polygon
                      points={[
                        `${stream.points[0]!.x},${bottom}`,
                        ...stream.points.map((p) => `${p.x},${p.y}`),
                        `${stream.points.at(-1)!.x},${bottom}`,
                      ].join(' ')}
                      fill="url(#throughput)"
                    />
                  </>
                )}
                <polyline
                  points={stream.points.map((point) => `${point.x},${point.y}`).join(' ')}
                  fill="none"
                  stroke={stream.color}
                  strokeWidth={2}
                  strokeLinejoin="round"
                />
                {stream.points.map((point, index) => (
                  <circle
                    key={index}
                    cx={point.x}
                    cy={point.y}
                    r={stream.points.length < 3 || index === stream.points.length - 1 ? 3 : 4}
                    className={
                      stream.points.length < 3 || index === stream.points.length - 1 ? undefined : 'chart-point'
                    }
                    fill={stream.color}
                  >
                    <title>
                      {formatDate(point.metric.at)} · {stream.label} · {text.loaded} {formatNumber(point.metric.loaded)}
                    </title>
                  </circle>
                ))}
              </g>
            ))}
            {ticks.map((instant, index) => (
              <g className="chart-time-tick" key={index} transform={`translate(${x(instant)},${bottom})`}>
                <line y2={5} stroke="var(--line)" />
                <text
                  y={22}
                  textAnchor={index === 0 ? 'start' : index === ticks.length - 1 ? 'end' : 'middle'}
                  fill="var(--muted)"
                  fontSize={11}
                >
                  {timeFormat.format(instant)}
                </text>
                <title>{formatDate(new Date(instant).toISOString())}</title>
              </g>
            ))}
          </svg>
        ) : (
          <Empty message={text.noMetrics} description="该时间范围内还没有写入记录" />
        )}
      </div>
      {hasTrend && !compact && (
        <>
          <div className="chart-time-context">
            <span>
              {formatDate(new Date(start).toISOString())} — {formatDate(new Date(end).toISOString())}
            </span>
            <span>
              {text.browserTimeZone} · {timeZone}
            </span>
          </div>
          <div className="chart-legend">
            {series.map((stream) => (
              <span key={stream.key}>
                <i style={{ backgroundColor: stream.color }} />
                {stream.label}
              </span>
            ))}
          </div>
        </>
      )}
    </div>
  )
}

export function ObservationToolbar({
  snapshot,
  node,
  pipeline,
  onNode,
  onPipeline,
  search,
  onSearch,
  timeRange,
  level,
  onLevel,
  code,
  onCode,
  codes,
  stage,
  onStage,
  status,
  onStatus,
  children,
}: {
  snapshot: Snapshot
  node?: string
  pipeline?: string
  onNode?: (value: string) => void
  onPipeline?: (value: string) => void
  search?: string
  onSearch?: (value: string) => void
  timeRange?: TimeRangeControl
  level?: string
  onLevel?: (value: string) => void
  code?: string
  stage?: string
  onStage?: (value: string) => void
  codes?: string[]
  onCode?: (value: string) => void
  status?: string
  onStatus?: (value: string) => void
  children?: ReactNode
}) {
  return (
    <div className="table-toolbar">
      {onSearch && (
        <SearchField
          label={text.searchLogs}
          placeholder={onStage ? '搜索批次 ID、命令或错误码' : '搜索日志内容或字段'}
          value={search ?? ''}
          onChange={onSearch}
        />
      )}
      {onNode && (
        <FilterSelect
          label={text.node}
          value={node ?? ''}
          onChange={onNode}
          options={snapshot.nodes.map((item) => ({ value: item.id, label: item.name }))}
        />
      )}
      {onPipeline && (
        <FilterSelect
          label={text.pipeline}
          value={pipeline ?? ''}
          onChange={onPipeline}
          options={snapshot.pipelines.map((item) => ({ value: item.id, label: item.name }))}
        />
      )}
      {onLevel && (
        <FilterSelect
          label={text.level}
          value={level ?? ''}
          onChange={onLevel}
          options={[
            { value: 'ERROR', label: '错误' },
            { value: 'WARN', label: '警告' },
            { value: 'INFO', label: '信息' },
            { value: 'DEBUG', label: '调试' },
          ]}
        />
      )}
      {onStage && (
        <FilterSelect
          label={text.stage}
          value={stage ?? ''}
          onChange={onStage}
          options={traceStages}
        />
      )}
      {onCode && (
        <FilterSelect
          label="错误码"
          value={code ?? ''}
          onChange={onCode}
          options={(codes ?? []).map((value) => ({ value, label: value }))}
        />
      )}
      {onStatus && (
        <FilterSelect
          label={text.status}
          value={status ?? ''}
          onChange={onStatus}
          options={['FAILED', 'SUCCEEDED', 'RUNNING', 'SENT', 'PENDING'].map(value => ({ value, label: text.states[value] ?? value }))}
        />
      )}
      <ResetFilters
        active={!!(node || pipeline || search || level || code || stage || status)}
        range={timeRange}
        onReset={() => {
          onNode?.('')
          onPipeline?.('')
          onSearch?.('')
          onLevel?.('')
          onCode?.('')
          onStage?.('')
          onStatus?.('')
        }}
      />
      {children}
      {timeRange && (
        <>
          <span className="toolbar-space" />
          <TimeRangeFields range={timeRange} />
        </>
      )}
    </div>
  )
}

export function PagedTable<T>({
  columns,
  rows,
  rowKey,
  initialSize = 20,
  resetKey = '',
  emptyMessage,
  emptyDescription,
}: {
  columns: TableColumn<T>[]
  rows: T[]
  rowKey: (row: T, index: number) => string
  resetKey?: string
  initialSize?: number
  emptyMessage?: string
  emptyDescription?: string
}) {
  const [pagination, setPagination] = useState({ key: resetKey, page: 0, size: initialSize })
  const maxPage = Math.max(0, Math.ceil(rows.length / pagination.size) - 1)
  const current = Math.min(pagination.key === resetKey ? pagination.page : 0, maxPage)
  if (!rows.length && (emptyMessage || emptyDescription)) {
    return <Empty message={emptyMessage} description={emptyDescription} />
  }
  return (
    <>
      <DataTable
        columns={columns}
        rows={rows.slice(current * pagination.size, (current + 1) * pagination.size)}
        rowKey={rowKey}
      />
      <Pagination
        total={rows.length}
        page={current}
        pageSize={pagination.size}
        onPage={(page) => setPagination({ ...pagination, key: resetKey, page })}
        onPageSize={(size) => setPagination({ key: resetKey, page: 0, size })}
      />
    </>
  )
}

// HistoryTable 渲染服务端分页的历史查询结果，加载失败时给出错误提示。
export function HistoryTable<T>({
  columns,
  history,
  rowKey,
  emptyMessage,
  emptyDescription,
}: {
  columns: TableColumn<T>[]
  history: HistoryResult<T>
  rowKey: (row: T, index: number) => string
  emptyMessage?: string
  emptyDescription?: string
}) {
  const { from, to } = history.range
  return (
    <>
      {history.page > 0 && (
        <p className="callout">
          {text.appliedTimeRange} · {from ? formatDate(from) : text.unboundedStart} —{' '}
          {to ? formatDate(to) : text.unboundedEnd}
        </p>
      )}
      {history.loading && !history.rows.length && (
        <p role="status" className="callout">
          {text.connecting}
        </p>
      )}
      {history.error && (
        <p role="alert" className="form-error">
          {history.error}
        </p>
      )}
      {history.rows.length > 0
        ? <DataTable columns={columns} rows={history.rows} rowKey={rowKey} />
        : !history.loading && !history.error && !history.range.error
          ? <Empty message={emptyMessage} description={emptyDescription} />
          : null}
      <Pagination
        total={history.total}
        page={history.page}
        pageSize={history.size}
        onPage={history.onPage}
        onPageSize={history.onSize}
      />
    </>
  )
}

// operatedRows 返回阶段自身操作的行数：阶段列已说明是哪种操作，因此不再分列。
function operatedRows(metric: Metric): number {
  switch (metric.stage?.toLowerCase()) {
    case 'select':
      return metric.selected
    case 'extract':
      return metric.extracted
    case 'transform':
      return metric.transformed
    default:
      return metric.loaded
  }
}

export function MetricsPage() {
  const snapshot = useConsole((state) => state.snapshot)
  const [node, setNode] = useState('')
  const pipeline = useConsole((state) => state.filter)
  const navigate = useConsole((state) => state.navigate)
  const readings = useMemo(() => pipeline ? pipelineViews(snapshot).get(pipeline)?.samples : undefined, [snapshot, pipeline])
  const timeRange = useTimeRange()
  const history = useHistoryQuery<Metric>(
    'metrics',
    timeRange.resolved.active,
    timeRange.resolved,
    { node_id: node, pipeline_id: pipeline },
    timeRange.refreshVersion,
  )
  const chartMetrics = history.summary?.series ?? []
  const columns: TableColumn<Metric>[] = [
    { title: text.at, render: (metric) => <span className="mono subtle">{formatDate(metric.at)}</span> },
    {
      title: text.node,
      render: (metric) => snapshot.nodes.find((node) => node.id === metric.node_id)?.name ?? metric.node_id,
    },
    {
      title: text.pipeline,
      render: (metric) =>
        snapshot.pipelines.find((pipeline) => pipeline.id === metric.pipeline_id)?.name ?? metric.pipeline_id,
    },
    { title: text.stage, render: (metric) => <span title={metric.stage}>{syncStageName(metric.stage)}</span> },
    { title: text.operatedRows, render: (metric) => formatNumber(operatedRows(metric)) },
    { title: text.failed, render: (metric) => formatNumber(metric.failed) },
    { title: text.skipped, render: (metric) => formatNumber(metric.skipped ?? 0) },
    {
      title: '位点差（GTID）',
      render: (metric) => (metric.has_position_gap ? formatNumber(metric.position_gap ?? 0) : '—'),
    },
    {
      title: '应用（ms）',
      render: (metric) => (metric.has_apply_delay ? formatNumber(metric.apply_delay_ms ?? 0) : '—'),
    },
    {
      title: '排队（ms）',
      render: (metric) => (metric.has_queue_delay ? formatNumber(metric.queue_delay_ms ?? 0) : '—'),
    },
    { title: '回环过滤', render: (metric) => formatNumber(metric.loop_filtered ?? 0) },
    {
      title: text.stages,
      render: (metric) => (
        <span className="mono subtle">
          {metric.select_ms} / {metric.extract_ms} / {metric.transform_ms} / {metric.load_ms}
        </span>
      ),
    },
  ]
  return (
    <>
      <DiagnosticContext pipeline={pipeline} page="metrics" />
      <section className="panel">
        <ObservationToolbar
          snapshot={snapshot}
          node={node}
          pipeline={pipeline}
          onNode={setNode}
          onPipeline={(value) => navigate('metrics', value)}
          timeRange={timeRange}
        />
      </section>
      {readings && (
        <section className="panel">
          <div className="panel-heading">
            <h2>最新同步延迟</h2>
            <span className="muted">不受历史时间范围限制</span>
          </div>
          <dl className="diagnostic-readings">
            {(Object.keys(latencyLabels) as Dimension[]).map((dimension) => (
              <div key={dimension}>
                <dt>{latencyLabels[dimension]}</dt>
                <dd>
                  {sampleText(readings[dimension], dimension)}
                  {readings[dimension] && <small>{formatDate(readings[dimension].at)}</small>}
                </dd>
              </div>
            ))}
          </dl>
        </section>
      )}
      <section className="panel chart-panel">
        <div className="panel-heading">
          <h2>{text.throughputTrend}</h2>
          <span className="muted">{text.loaded}</span>
        </div>
        {history.loading && !chartMetrics.length ? (
          <div className="callout" role="status">
            正在读取写入趋势…
          </div>
        ) : !history.range.from || !history.range.to ? (
          <p className="callout">请同时设置开始和结束时间以查看趋势。</p>
        ) : (
          <MetricChart metrics={chartMetrics} range={history.range} />
        )}
      </section>
      <details className="panel diagnostic-fold">
        <summary>阶段采样明细{history.total > 0 && ` · ${formatNumber(history.total)} 条`}</summary>
        <HistoryTable
          columns={columns}
          history={history}
          rowKey={metricKey}
          emptyMessage="所选范围内没有采样"
          emptyDescription="扩大时间范围，或检查管道是否已启动。"
        />
      </details>
    </>
  )
}
