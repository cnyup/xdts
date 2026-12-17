import { lazy, Suspense, useEffect, useState } from 'react'
import {
  ArrowRight,
  Bell,
  ChartNoAxesCombined,
  Check,
  ChevronRight,
  CircleCheck,
  GitFork,
  Layers,
  Plus,
  Server,
  Workflow,
} from 'lucide-react'
import type { LucideIcon } from 'lucide-react'
import { text } from '../i18n'
import { accessible, navigation } from '../navigation'
import { canWrite } from '../model'
import type { MetricPoint, Page, Resource, Snapshot } from '../model'
import { referenceLabel, defaultEntity } from '../schema'
import { useConsole } from '../store'
import { Badge, Empty } from './UI'
import { formatDate, formatNumber } from '../format'
import { MetricChart, PagedTable } from './Telemetry'
import { useVisibleInterval } from '../useVisibleInterval'
import { queryHistory } from '../history'
import { errorMessage } from '../api'
import type { ResolvedTimeRange } from '../timeRange'
import { PageHeading } from './PageHeading'
import { currentAlarms, latencyLabels, needsAttention, pipelineViews } from '../operations'
import type { Dimension, PipelineView } from '../operations'
import { Delay, Direction, PipelineState } from './Health'

const EntityEditor = lazy(() => import('./EntityEditor').then((module) => ({ default: module.EntityEditor })))

function Trend({ minutes }: { minutes: number }) {
  const [result, setResult] = useState<{ series: MetricPoint[]; range: ResolvedTimeRange }>()
  const [error, setError] = useState('')
  const refreshVersion = useConsole((state) => state.refreshVersion)
  const [tick, setTick] = useState(0)
  useVisibleInterval(() => setTick((value) => value + 1), 30000)
  useEffect(() => {
    const controller = new AbortController()
    const to = Date.now()
    const range = {
      active: true,
      from: new Date(to - minutes * 60000).toISOString(),
      to: new Date(to).toISOString(),
      error: '',
      key: '',
    }
    void queryHistory<MetricPoint>('metrics', range, {}, 1, 0, { signal: controller.signal, summary_only: true })
      .then((page) => {
        if (controller.signal.aborted) return
        // 管理端按时间、节点和管道分组。只合并同一时间桶的 LOAD 数据，保持总量与悬浮提示的口径一致。
        const series = new Map<string, MetricPoint>()
        for (const point of page.summary?.series ?? []) {
          if (!Number.isFinite(point.loaded) || !Number.isFinite(Date.parse(point.at))) continue
          const loaded = (series.get(point.at)?.loaded ?? 0) + point.loaded
          series.set(point.at, { at: point.at, loaded, pipeline_id: '', node_id: '' })
        }
        setResult({ series: [...series.values()], range })
        setError('')
      })
      .catch((reason) => {
        if (!controller.signal.aborted) setError(errorMessage(reason))
      })
    return () => controller.abort()
  }, [minutes, refreshVersion, tick])
  return (
    <>
      {error && (
        <div className="form-error" role="alert">
          {error}{' '}
          <button className="text-link" onClick={() => setTick(tick + 1)}>
            {text.retry}
          </button>
        </div>
      )}
      {result ? (
        <>
          <div className="trend-caption">
            累计写入{' '}
            <strong>
              {result.series.length ? formatNumber(result.series.reduce((sum, point) => sum + point.loaded, 0)) : '—'}
            </strong>{' '}
            行
          </div>
          <MetricChart metrics={result.series} range={result.range} compact />
        </>
      ) : (
        !error && (
          <div className="loading-view" role="status">
            <i />
            <i />
            <i />
          </div>
        )
      )}
    </>
  )
}

function DelayRanking({ rows }: { rows: PipelineView[] }) {
  const [dimension, setDimension] = useState<Dimension>('apply')
  const navigate = useConsole((state) => state.navigate)
  const ranked = rows
    .filter((row) => row.samples[dimension] && !['STOP', 'PAUSE'].includes(row.state))
    .sort((a, b) => b.samples[dimension]!.value - a.samples[dimension]!.value)
    .slice(0, 5)
  const max = Math.max(1, ranked[0]?.samples[dimension]?.value ?? 0)
  return (
    <section className="panel ranking">
      <div className="panel-heading">
        <h2>延迟排行</h2>
        <button className="text-link small" onClick={() => navigate('metrics')}>
          指标分析
          <ChevronRight size={14} />
        </button>
      </div>
      <div className="segments" aria-label="延迟口径">
        {(Object.keys(latencyLabels) as Dimension[]).map((key) => (
          <button key={key} aria-pressed={dimension === key} onClick={() => setDimension(key)}>
            {latencyLabels[key]}
          </button>
        ))}
      </div>
      {ranked.length ? (
        <ol>
          {ranked.map((row, i) => (
            <li key={row.pipeline.id}>
              <button onClick={() => navigate('metrics', row.pipeline.id)}>
                <small>{i + 1}</small>
                <span>{row.pipeline.name}</span>
                <Delay dimension={dimension} row={row} />
                <i style={{ transform: 'scaleX(' + row.samples[dimension]!.value / max + ')' }} />
              </button>
            </li>
          ))}
        </ol>
      ) : (
        <Empty message="暂无可比较的采样" description="运行中的管道上报该指标后显示排行" />
      )}
    </section>
  )
}

function Stat({
  value,
  total,
  label,
  note,
  icon: Icon,
  page,
  filter,
  warn,
}: {
  value: number
  total?: number
  label: string
  note: string
  icon: LucideIcon
  page: Page
  filter?: string
  warn?: boolean
}) {
  const navigate = useConsole((state) => state.navigate)
  return (
    <button className={'stat' + (warn ? ' warn' : '')} onClick={() => navigate(page, filter)}>
      <span>
        <Icon size={17} />
        {label}
        <ChevronRight size={15} />
      </span>
      <strong>
        {formatNumber(value)}
        {total !== undefined && <small> / {formatNumber(total)}</small>}
      </strong>
      <span>{note}</span>
    </button>
  )
}

const setupSteps = [
  ['nodes', '部署节点', '注册设备并生成部署包'],
  ['sources', '接入数据源', '配置源库与目标库'],
  ['channels', '创建通道', '设置同步与一致性策略'],
  ['mappings', '配置映射', '选择库表与字段规则'],
  ['pipelines', '创建管道', '连接两端并配置同步'],
] as const

function Setup({ snapshot, open }: { snapshot: Snapshot; open: (resource: Resource) => void }) {
  const { user, navigate } = useConsole()
  return (
    <section className="panel setup">
      <div className="panel-heading">
        <h2>配置第一条同步链路</h2>
        <span>保存配置后，在同步通道中启动任务</span>
      </div>
      <ol>
        {setupSteps.map(([resource, label, help], i) => {
          const done = snapshot[resource].length >= (resource === 'sources' ? 2 : 1)
          return (
            <li key={resource}>
              <button
                onClick={() =>
                  done || !canWrite(user, resource, snapshot.roles) ? navigate(resource) : open(resource)
                }
              >
                <b className={done ? 'done' : ''}>{done ? <Check size={16} /> : i + 1}</b>
                <strong>{label}</strong>
                <span>{help}</span>
              </button>
            </li>
          )
        })}
      </ol>
    </section>
  )
}

function Signals({ snapshot }: { snapshot: Snapshot }) {
  const navigate = useConsole((state) => state.navigate)
  const alarms = currentAlarms(snapshot)
  return (
    <div className="signals">
      <section className="panel">
        <div className="panel-heading">
          <h2>当前告警</h2>
          <button className="text-link small" onClick={() => navigate('alarms', 'ALARMING')}>
            查看全部
            <ChevronRight size={14} />
          </button>
        </div>
        {alarms.length ? (
          alarms.slice(0, 4).map((event) => (
            <button key={event.id} className="signal-item" onClick={() => navigate('logs', event.pipeline_id)}>
              <Bell size={16} />
              <span>
                <strong>{referenceLabel(snapshot, 'alarm_rules', event.rule_id)}</strong>
                {event.message || referenceLabel(snapshot, 'pipelines', event.pipeline_id)}
              </span>
              <time>{formatDate(event.at)}</time>
            </button>
          ))
        ) : (
          <div className="all-clear">
            <CircleCheck size={18} />
            当前没有未恢复的告警
          </div>
        )}
      </section>
      <section className="panel">
        <div className="panel-heading">
          <h2>{text.recentLogs}</h2>
          <button className="text-link small" onClick={() => navigate('logs')}>
            查看全部
            <ChevronRight size={14} />
          </button>
        </div>
        {snapshot.logs.length ? (
          snapshot.logs
            .toReversed()
            .slice(0, 4)
            .map((log) => (
              <button className="signal-item" key={log.id} onClick={() => navigate('logs', log.pipeline_id)}>
                <Badge value={log.level} />
                <span>
                  <strong>{referenceLabel(snapshot, 'nodes', log.node_id)}</strong>
                  {log.message}
                </span>
                <time>{formatDate(log.at)}</time>
              </button>
            ))
        ) : (
          <div className="all-clear">等待节点上报日志</div>
        )}
      </section>
    </div>
  )
}

export function Overview() {
  const { snapshot, navigate, user } = useConsole()
  const [minutes, setMinutes] = useState(30)
  const [creating, setCreating] = useState<Resource>()
  const [attention, setAttention] = useState(false)
  const rows = [...pipelineViews(snapshot).values()]
  if (user && !['ADMIN', 'OPERATOR', 'VIEWER'].includes(user.role)) {
    const role = snapshot.roles.find((r) => r.id === user.role)
    return (
      <>
        <PageHeading page="overview" />
        <section className="panel">
          <div className="panel-heading">
            <h2>{role?.name ?? '工作台'}</h2>
            <span>{role?.description}</span>
          </div>
          <div className="role-links">
            {navigation
              .flatMap((group) => group.items)
              .filter((item) => item.page !== 'overview' && accessible(item.page, user.role, snapshot.roles))
              .map(({ page, icon: Icon }) => (
                <button key={page} onClick={() => navigate(page)}>
                  <Icon size={18} />
                  {text[page]}
                  <small>{canWrite(user, page, snapshot.roles) ? '读写' : '只读'}</small>
                  <ChevronRight size={15} />
                </button>
              ))}
          </div>
        </section>
      </>
    )
  }
  const alerts = currentAlarms(snapshot).length
  const problems = rows.filter(needsAttention)
  const full = rows.filter((row) => row.state === 'FULL_SYNC').length
  const online = snapshot.nodes.filter((node) => node.status === 'ONLINE').length
  const create = rows.length
    ? setupSteps[4]
    : (setupSteps.find(([key]) => snapshot[key].length < (key === 'sources' ? 2 : 1)) ?? setupSteps[4])
  return (
    <>
      <PageHeading page="overview">
        <button className="button secondary" onClick={() => navigate('topology')}>
          <GitFork size={16} />
          同步拓扑
        </button>
        {canWrite(user, create[0], snapshot.roles) && (
          <button className="button primary" onClick={() => setCreating(create[0])}>
            <Plus size={17} />
            {create[1]}
          </button>
        )}
      </PageHeading>
      <div className="overview-stats">
        <Stat
          label="运行管道"
          page="pipelines"
          icon={Workflow}
          value={rows.filter((row) => row.state === 'RUNNING').length}
          total={rows.length}
          note={problems.length + ' 条需关注'}
          warn={problems.length > 0}
        />
        <Stat
          label="在线节点"
          page="nodes"
          icon={Server}
          value={online}
          total={snapshot.nodes.length}
          note={snapshot.sources.length + ' 个数据源'}
        />
        <Stat
          label="全量同步中"
          page="fullsync"
          icon={Layers}
          value={full}
          note={snapshot.channels.filter((channel) => channel.status === 'START').length + ' 个通道已启动'}
        />
        <Stat
          label="未恢复告警"
          page="alarms"
          filter="ALARMING"
          icon={Bell}
          value={alerts}
          note={snapshot.alarm_rules.filter((rule) => rule.enabled).length + ' 条规则已启用'}
          warn={alerts > 0}
        />
      </div>
      {!rows.length && <Setup snapshot={snapshot} open={setCreating} />}
      <div className="trends">
        <section className="panel overview-trend">
          <div className="panel-heading">
            <h2>
              <ChartNoAxesCombined size={18} />
              写入趋势
            </h2>
            <div className="segments">
              {[15, 30, 60, 180].map((n) => (
                <button key={n} aria-pressed={minutes === n} onClick={() => setMinutes(n)}>
                  {n < 60 ? n + ' 分钟' : n / 60 + ' 小时'}
                </button>
              ))}
            </div>
          </div>
          <Trend key={minutes} minutes={minutes} />
        </section>
        <DelayRanking rows={rows} />
      </div>
      {!!rows.length && (
        <section className="panel">
          <div className="panel-heading">
            <h2>管道巡检</h2>
            <button className="focus-toggle" aria-pressed={attention} onClick={() => setAttention(!attention)}>
              仅需关注 <b>{problems.length}</b>
            </button>
            <button className="text-link small" onClick={() => navigate('pipelines')}>
              管理管道
              <ArrowRight size={14} />
            </button>
          </div>
          {attention && !problems.length ? (
            <div className="all-clear">
              <CircleCheck size={18} />
              没有异常、离线或告警中的管道
            </div>
          ) : (
            <PagedTable
              initialSize={5}
              rows={
                attention ? problems : rows.toSorted((a, b) => Number(needsAttention(b)) - Number(needsAttention(a)))
              }
              resetKey={String(attention)}
              rowKey={(row) => row.pipeline.id}
              columns={[
                {
                  title: '管道 / 通道',
                  render: (row) => (
                    <div className="entity-name">
                      <button className="text-link" onClick={() => navigate('pipelines', row.pipeline.id)}>
                        {row.pipeline.name}
                      </button>
                      <span>{row.channel?.name}</span>
                    </div>
                  ),
                },
                { title: '源库 → 目标库', render: (row) => <Direction row={row} /> },
                { title: '运行状态', render: (row) => <PipelineState row={row} /> },
                { title: '位点差', render: (row) => <Delay row={row} dimension="gap" /> },
                { title: '应用延迟', render: (row) => <Delay row={row} dimension="apply" /> },
                { title: '队列延迟', render: (row) => <Delay row={row} dimension="queue" /> },
                {
                  title: '排查',
                  render: (row) => (
                    <div className="row-actions">
                      <button className="text-link" onClick={() => navigate('logs', row.pipeline.id)}>
                        日志
                      </button>
                      <button className="text-link" onClick={() => navigate('positions', row.pipeline.id)}>
                        位点
                      </button>
                    </div>
                  ),
                },
              ]}
            />
          )}
        </section>
      )}
      <Signals snapshot={snapshot} />
      {creating && (
        <Suspense
          fallback={
            <div className="notification" role="status">
              正在加载配置表单…
            </div>
          }
        >
          <EntityEditor
            resource={creating}
            creating
            entity={defaultEntity(creating)}
            onClose={() => setCreating(undefined)}
          />
        </Suspense>
      )}
    </>
  )
}
