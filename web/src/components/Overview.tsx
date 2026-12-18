import { useEffect, useState } from 'react'
import {
  ArrowRight,
  Bell,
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
import { pageTitle, text } from '../i18n'
import { accessible, navigation } from '../navigation'
import { canWrite } from '../model'
import type { MetricPoint, Page, Resource, Snapshot, User } from '../model'
import { referenceLabel } from '../schema'
import { useConsole } from '../store'
import { Badge, Empty } from './UI'
import { formatDate, formatNumber } from '../format'
import { MetricChart, PagedTable } from './Telemetry'
import { useVisibleInterval } from '../useVisibleInterval'
import { queryHistory } from '../history'
import { errorMessage } from '../api'
import type { ResolvedTimeRange } from '../timeRange'
import { PageHeading } from './PageHeading'
import { currentAlarms, latencyLabels, needsReview, pipelineNextAction, pipelineViews } from '../operations'
import type { Dimension, PipelineView } from '../operations'
import { Delay, Direction, PipelineState } from './Health'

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

function FirstSync({ snapshot, user }: { snapshot: Snapshot; user: User }) {
  const navigate = useConsole((state) => state.navigate)
  const readable = (resource: Resource) => accessible(resource, user.role, snapshot.roles)
  const enabledNodes = snapshot.nodes.filter((node) => node.enabled)
  const online = enabledNodes.filter((node) => node.status === 'ONLINE').length
  const nodeIDs = new Set(enabledNodes.map((node) => node.id))
  const sources = snapshot.sources.filter((source) => readable('nodes') ? nodeIDs.has(source.node_id) : !!source.node_id).length
  const mappings = snapshot.mappings.length
  const channels = snapshot.channels.filter((channel) => channel.status === 'STOP').length
  const canRegisterNode = canWrite(user, 'nodes', snapshot.roles)
  const steps = [
    {
      resource: 'nodes',
      title: '部署同步节点',
      done: online > 0,
      progress: online ? `${online} 个节点已上线` : enabledNodes.length ? '等待节点上线' : '待注册节点',
      instruction: enabledNodes.length
        ? '下载节点部署包并在能访问 MySQL 的机器上启动节点。节点上线后就能测试数据库连接。'
        : canRegisterNode
          ? '先注册一个节点。节点负责连接 MySQL，源库和目标库也可以各用一个节点。'
          : '请让管理员注册并部署节点。节点上线后即可配置 MySQL 数据源。',
      create: enabledNodes.length === 0,
      action: enabledNodes.length ? '查看节点部署' : '注册节点',
    },
    {
      resource: 'sources',
      title: '添加 MySQL 连接',
      done: sources >= 2,
      progress: `已登记 ${sources} 个数据源`,
      instruction: '分别登记源库和目标库的地址与账号，然后从节点测试连接。',
      create: true,
      action: '新建数据源',
    },
    {
      resource: 'mappings',
      title: '选择要同步的库表',
      done: mappings > 0,
      progress: mappings ? `${mappings} 条库表映射` : '待定义同步范围',
      instruction: '用库表映射指定读取哪些表，以及把数据写入哪里。',
      create: true,
      action: '新建库表映射',
    },
    {
      resource: 'channels',
      title: '创建同步通道',
      done: channels > 0,
      progress: channels ? `${channels} 个已停止的通道` : '待准备通道',
      instruction: '通道负责统一启停其中的管道。第一条管道可以使用一个独立的通道。',
      create: true,
      action: '新建通道',
    },
    {
      resource: 'pipelines',
      title: '创建同步管道',
      done: false,
      progress: '待选择两端和库表',
      instruction: '选择源库、目标库和库表映射。保存后可以前往全量同步复制已有数据。',
      create: true,
      action: '新建管道',
    },
  ] as const
  const visible = steps.filter((step) => readable(step.resource))
  const next = visible.find((step) => !step.done) ?? steps[4]
  const create = next.create && canWrite(user, next.resource, snapshot.roles)
  return (
    <section className="panel first-sync" aria-labelledby="first-sync-title">
      <div className="first-sync-next">
        <div className="first-sync-flow" aria-hidden="true"><Workflow size={24} /></div>
        <div>
          <h2 id="first-sync-title">配置第一条同步管道</h2>
          <h3>{next.title}</h3>
          <p>{next.instruction}</p>
        </div>
        <button className="button primary" onClick={() => navigate(next.resource, '', create ? 'new' : '')}>
          {create || !next.create ? next.action : `查看${pageTitle(next.resource)}`}
          <ArrowRight size={17} aria-hidden="true" />
        </button>
      </div>
      <ol className="first-sync-steps" aria-label="配置进度">
        {visible.map((step) => (
          <li key={step.resource} aria-current={step === next ? 'step' : undefined} data-done={step.done}>
            <button type="button" onClick={() => navigate(step.resource)}>
              <span className="first-sync-mark" aria-hidden="true">{step.done && <Check size={15} />}</span>
              <span><strong>{step.title}</strong><small>{step.progress}</small></span>
              <ChevronRight size={15} aria-hidden="true" />
            </button>
          </li>
        ))}
      </ol>
    </section>
  )
}

function Signals({ snapshot, user }: { snapshot: Snapshot; user: User }) {
  const navigate = useConsole((state) => state.navigate)
  const alarms = currentAlarms(snapshot)
  const alerts = accessible('alarms', user.role, snapshot.roles)
  const logs = accessible('logs', user.role, snapshot.roles)
  if (!alerts && !logs) return null
  return (
    <div className={alerts && logs ? 'signals' : undefined}>
      {alerts && <section className="panel">
        <div className="panel-heading">
          <h2>当前告警</h2>
          <button className="text-link small" onClick={() => navigate('alarms', 'ALARMING')}>
            查看全部
            <ChevronRight size={14} />
          </button>
        </div>
        {alarms.length ? (
          alarms.slice(0, 4).map((event) => (
            <button key={event.id} className="signal-item" onClick={() => navigate('alarms', event.pipeline_id || 'ALARMING', 'current')}>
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
      </section>}
      {logs && <section className="panel">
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
      </section>}
    </div>
  )
}

function PipelineWork({ rows, user, snapshot }: { rows: PipelineView[]; user: User; snapshot: Snapshot }) {
  const navigate = useConsole((state) => state.navigate)
  const [selection, setSelection] = useState<'attention' | 'all'>()
  const problems = rows.filter(needsReview)
  const attention = (selection ?? (problems.length ? 'attention' : 'all')) === 'attention'
  const readable = (page: Page) => accessible(page, user.role, snapshot.roles)

  return (
    <section className="panel pipeline-work">
      <div className="panel-heading">
        <h2>同步管道</h2>
        <div className="segments" role="group" aria-label="管道范围">
          <button aria-pressed={attention} onClick={() => setSelection('attention')}>待处理 {problems.length}</button>
          <button aria-pressed={!attention} onClick={() => setSelection('all')}>全部 {rows.length}</button>
        </div>
      </div>
      {attention && !problems.length ? (
        <div className="all-clear"><CircleCheck size={18} />当前没有待处理的管道</div>
      ) : (
        <PagedTable
          initialSize={5}
          rows={attention ? problems : rows.toSorted((a, b) => Number(needsReview(b)) - Number(needsReview(a)))}
          resetKey={String(attention)}
          rowKey={(row) => row.pipeline.id}
          columns={[
            {
              title: '管道',
              render: (row) => (
                <div className="entity-name">
                  <button className="text-link" onClick={() => navigate('pipelines', row.pipeline.id, 'details')}>
                    {row.pipeline.name}
                  </button>
                  {row.channel && <span>{row.channel.name}</span>}
                </div>
              ),
            },
            { title: '源库 → 目标库', render: (row) => <Direction row={row} /> },
            {
              title: '当前状态',
              render: (row) => (
                <div className="pipeline-work-state">
                  <PipelineState row={row} />
                  {needsReview(row) && (row.message || row.sync?.message) && (
                    <p>{row.message || row.sync?.message}</p>
                  )}
                </div>
              ),
            },
            { title: '写入延迟', render: (row) => <Delay row={row} dimension="apply" /> },
            {
              title: '下一步',
              render: (row) => {
                const action = pipelineNextAction(row, snapshot, readable)
                return (
                  <button className="text-link" onClick={() => action
                    ? navigate(action.page, action.filter, action.view)
                    : navigate('pipelines', row.pipeline.id, 'details')}>
                    {action?.label ?? '查看管道详情'}<ArrowRight size={13} aria-hidden="true" />
                  </button>
                )
              },
            },
          ]}
        />
      )}
    </section>
  )
}

function WorkspaceLinks({ user, snapshot }: { user: User; snapshot: Snapshot }) {
  const navigate = useConsole((state) => state.navigate)
  const groups = navigation.map((group) => ({
    ...group,
    items: group.items.filter(({ page }) => page !== 'overview' && accessible(page, user.role, snapshot.roles)),
  })).filter((group) => group.items.length > 0)
  return groups.length ? (
    <div className="workspace-links">
      {groups.map((group) => (
        <section className="panel" key={group.id}>
          <div className="panel-heading"><h2>{group.label}</h2></div>
          <div className="role-links">
            {group.items.map(({ page, icon: Icon }) => (
              <button key={page} onClick={() => navigate(page)}>
                <Icon size={18} aria-hidden="true" />
                {pageTitle(page)}
                <small>{canWrite(user, page, snapshot.roles) ? '读写' : '只读'}</small>
                <ChevronRight size={15} aria-hidden="true" />
              </button>
            ))}
          </div>
        </section>
      ))}
    </div>
  ) : (
    <section className="panel"><Empty message="当前账号还没有功能权限" description="请联系管理员分配所需权限。" /></section>
  )
}

export function Overview() {
  const { snapshot, navigate, user } = useConsole()
  const [minutes, setMinutes] = useState(30)
  const [showTrends, setShowTrends] = useState(false)
  if (!user) return null

  const customRole = !['ADMIN', 'OPERATOR', 'VIEWER'].includes(user.role)
  const rows = [...pipelineViews(snapshot).values()]
  const alerts = currentAlarms(snapshot).length
  const problems = rows.filter(needsReview).length
  const full = rows.filter((row) => row.state === 'FULL_SYNC').length
  const running = rows.filter((row) => row.state === 'RUNNING').length
  const online = snapshot.nodes.filter((node) => node.enabled && node.status === 'ONLINE').length
  const canCreate = canWrite(user, 'pipelines', snapshot.roles)

  if (customRole)
    return <><PageHeading page="overview" /><WorkspaceLinks user={user} snapshot={snapshot} /></>
  if (!rows.length) {
    return (
      <>
        <PageHeading page="overview" />
        {canCreate ? <FirstSync snapshot={snapshot} user={user} /> : (
          <section className="panel">
            <Empty message="还没有同步管道" description="管道创建后，可在这里查看同步状态和告警。" />
          </section>
        )}
      </>
    )
  }
  return (
    <>
      <PageHeading page="overview">
        <button className="button secondary" onClick={() => navigate('topology')}>
          <GitFork size={16} aria-hidden="true" /> 同步拓扑
        </button>
        {canCreate && (
          <button className="button primary" onClick={() => navigate('pipelines', '', 'new')}>
            <Plus size={17} aria-hidden="true" /> 新建管道
          </button>
        )}
      </PageHeading>
      <div className="overview-stats">
        <Stat label="运行管道" page="pipelines" icon={Workflow} value={running} total={rows.length}
          note={problems ? `${problems} 条待处理` : '没有待处理的管道'} warn={problems > 0} />
        <Stat label="在线节点" page="nodes" icon={Server} value={online} total={snapshot.nodes.length}
          note={snapshot.sources.length + ' 个 MySQL 数据源'} />
        <Stat label="全量进行中" page="fullsync" icon={Layers} value={full}
          note={snapshot.channels.filter((channel) => channel.status === 'START').length + ' 个通道已启动'} />
        <Stat label="未恢复告警" page="alarms" filter="ALARMING" icon={Bell} value={alerts}
          note={snapshot.alarm_rules.filter((rule) => rule.enabled).length + ' 条规则已启用'} warn={alerts > 0} />
      </div>
      <PipelineWork rows={rows} user={user} snapshot={snapshot} />
      <Signals snapshot={snapshot} user={user} />
      <details className="overview-analysis" onToggle={(event) => setShowTrends(event.currentTarget.open)}>
        <summary>写入和延迟趋势</summary>
        {showTrends && (
          <div className="trends">
            <section className="panel overview-trend">
              <div className="panel-heading">
                <h2>写入趋势</h2>
                <div className="segments" role="group" aria-label="写入趋势时间范围">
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
        )}
      </details>
    </>
  )
}
