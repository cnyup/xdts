import { useMemo, useState } from 'react'
import { formatHash, useConsole } from '../store'
import { accessible } from '../navigation'
import { ArrowRight, Database, Repeat2 } from 'lucide-react'
import type { Pipeline, Snapshot } from '../model'
import { analyzeTopology } from '../topology'
import { useTopology } from '../stores/topologyStore'
import { FlowPath, FlowToggle } from './FlowPath'
import { SearchField, ResetFilters } from './Filters'
import { needsAttention, pipelineViews } from '../operations'
import { text } from '../i18n'
import { Badge, Empty } from './UI'
import { PageTabs } from './PageTabs'
import { DiagnosticContext } from './DiagnosticContext'

const pathTo = (pipeline: Pipeline) => formatHash('pipelines', pipeline.id)

// 从各根节点按广度分层。纯环从首个源节点开始，回边沿列间空隙绘制。
function layout(pipelines: Pipeline[]) {
  const graph = new Map<string, Set<string>>()
  const targets = new Set<string>()
  for (const { source_id: a, target_id: b } of pipelines) {
    if (!a || !b) continue
    if (!graph.has(a)) graph.set(a, new Set())
    graph.get(a)!.add(b)
    targets.add(b)
  }
  const ranks = new Map<string, number>()
  function walk(queue: string[]) {
    for (const source of queue) ranks.set(source, 0)
    for (const id of queue) {
      for (const to of graph.get(id) ?? []) {
        if (ranks.has(to)) continue
        ranks.set(to, ranks.get(id)! + 1)
        queue.push(to)
      }
    }
  }
  walk([...graph.keys()].filter((id) => !targets.has(id)))
  for (const id of graph.keys()) if (!ranks.has(id)) walk([id])
  const counts: number[] = []
  ranks.forEach((rank) => {
    counts[rank] = (counts[rank] ?? 0) + 1
  })
  const height = Math.max(2, ...counts) * 104 + 36
  const index = new Map<number, number>()
  const nodes = new Map<string, { x: number; y: number }>()
  for (const [id, rank] of ranks) {
    const n = index.get(rank) ?? 0
    index.set(rank, n + 1)
    nodes.set(id, { x: 124 + rank * 284, y: height / 2 + (n - (counts[rank]! - 1) / 2) * 104 })
  }
  return { nodes, width: Math.max(1, counts.length) * 284 - 30, height }
}

function shortName(name: string) {
  let width = 0,
    shown = ''
  for (const character of name) {
    width += character.charCodeAt(0) > 255 ? 2 : 1
    if (width > 14) return shown + '…'
    shown += character
  }
  return shown
}

function Graph({
  pipelines,
  names,
  loops,
  states,
}: {
  states: Map<string, string>
  pipelines: Pipeline[]
  names: Map<string, string>
  loops: Set<string>
}) {
  const { nodes, width, height } = layout(pipelines)
  const canReadSources = useConsole((s) => !!s.user && accessible('sources', s.user.role, s.snapshot.roles))
  const visited = new Map<string, number>()
  return (
    <div className="topology-canvas" tabIndex={0} role="region" aria-label="数据源连接图">
      <svg width={width} height={height} style={{ maxWidth: 'none' }} viewBox={'0 0 ' + width + ' ' + height}>
        <defs>
          {['#09816b', '#b67820'].map((color, i) => (
            <marker key={color} id={'tip' + i} markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
              <path fill={color} d="M0,0 L8,4 L0,8 L2,4Z" />
            </marker>
          ))}
        </defs>
        {pipelines.map((p) => {
          const s = nodes.get(p.source_id!),
            t = nodes.get(p.target_id!)
          if (!s || !t || s === t) return null
          const loop = loops.has(p.id)
          const state = states.get(p.id)
          const active = state === 'RUNNING' || state === 'FULL_SYNC'
          const key = JSON.stringify([p.source_id, p.target_id])
          const n = visited.get(key) ?? 0
          visited.set(key, n + 1)
          const sign = s.x > t.x ? -1 : 1
          const offset = sign * (loop ? -9 : 0) + (n % 4) * 5
          const x1 = s.x + sign * 86,
            x2 = t.x - sign * 86
          const y1 = s.y + offset,
            y2 = t.y + offset
          let endX = x2
          let d = `M${x1} ${y1} C${x1 + sign * 62} ${y1} ${x2 - sign * 62} ${y2} ${x2} ${y2}`
          if (s.x === t.x) {
            const side = s.y > t.y ? -1 : 1
            const x = s.x + side * 86
            endX = x
            d = `M${x} ${y1} h${side * 29} V${y2} H${x}`
          } else if (Math.abs(t.x - s.x) > 284) {
            const via = s.y + (sign > 0 ? -49 : 49)
            d = `M${x1} ${y1} h${sign * 36} V${via} H${x2 - sign * 36} V${y2} H${x2}`
          }
          return (
            <a key={p.id} href={pathTo(p)} aria-label={'查看管道 ' + p.name}>
              <title>
                {p.name} · {text.states[state ?? 'WAITING']} · {p.parameters.sync_ddl ? 'DML + DDL' : 'DML'}
              </title>
              <path d={d} stroke="transparent" strokeWidth={15} fill="none" />
              <path
                d={d}
                stroke={loop ? '#b67820' : '#09816b'}
                strokeWidth={1.9}
                strokeDasharray={p.parameters.sync_ddl ? undefined : '6 4'}
                fill="none"
                markerEnd={loop ? 'url(#tip1)' : 'url(#tip0)'}
                opacity={active ? 1 : 0.55}
              />
              {active && (
                <FlowPath
                  d={d}
                  color={loop ? '#dd8915' : '#00aa89'}
                  duration={Math.abs(t.x - s.x) > 284 ? 3.4 : 1.9}
                  end={[endX, y2]}
                />
              )}
            </a>
          )
        })}
        {[...nodes].map(([id, { x, y }]) => {
          const name = names.get(id) ?? id
          const card = (
            <>
              <title>{name}</title>
              <rect x={x - 85} y={y - 26} width={170} height={52} rx={9} fill="white" stroke="#bdcfce" />
              <Database x={x - 72} y={y - 9} width={18} height={18} color="#087866" />
              <text x={x - 44} y={y + 5} fill="#213638" fontSize={13} fontWeight={550}>
                {shortName(name)}
              </text>
            </>
          )
          return canReadSources ? (
            <a key={id} href={formatHash('sources', id)} aria-label={'数据源 ' + name}>
              {card}
            </a>
          ) : (
            <g key={id}>{card}</g>
          )
        })}
      </svg>
    </div>
  )
}

export function TopologyPage({ snapshot }: { snapshot: Snapshot }) {
  const { pipelines, sources } = snapshot
  const { filter: pipeline, view, user, navigate } = useConsole()
  const [paused, setPaused] = useState(false)
  const views = useMemo(() => pipelineViews(snapshot), [snapshot])
  const states = new Map([...views].map(([id, row]) => [id, row.state]))
  const { filter, select } = useTopology()
  const [search, setSearch] = useState('')
  const { loops, error } = useMemo(() => analyzeTopology(pipelines), [pipelines])
  const names = new Map(sources.map((s) => [s.id, s.name]))
  const channels = new Map(snapshot.channels.map((c) => [c.id, c.name]))
  const canReadLogs = user && accessible('logs', user.role, snapshot.roles)
  const graph = view === 'graph'
  const term = search.toLowerCase().trim()
  const scoped = pipeline ? pipelines.filter(({ id }) => id === pipeline) : pipelines
  const attention = new Set([...views.values()].filter(needsAttention).map((row) => row.pipeline.id))
  const filters = [
    { key: 'all', label: '全部路径', test: () => true },
    { key: 'attention', label: '需要处理', test: (p: Pipeline) => attention.has(p.id) },
    { key: 'loop', label: '同步环路', test: (p: Pipeline) => loops.has(p.id) },
    { key: 'ddl', label: '同步表结构', test: (p: Pipeline) => p.parameters.sync_ddl },
  ] as const
  const selected = filters.find((option) => option.key === filter) ?? filters[0]
  const visible = scoped.filter(
    (p) =>
      selected.test(p) &&
      [
        p.name,
        p.id,
        p.source_id,
        p.target_id,
        names.get(p.source_id!),
        names.get(p.target_id!),
        channels.get(p.channel_id),
      ].some((name) => name?.toLowerCase().includes(term)),
  )
  const visibleByAttention = visible.toSorted(
    (left, right) => Number(attention.has(right.id)) - Number(attention.has(left.id)),
  )
  return (
    <>
      <DiagnosticContext pipeline={pipeline} page="topology" />
      <section className={paused ? 'panel flow-paused' : 'panel'}>
        <PageTabs
          page="topology"
          label="拓扑视图"
          value={graph ? 'graph' : 'list'}
          tabs={[
            ['list', '同步路径'],
            ['graph', '连接图'],
          ]}
        >
          <div className="table-toolbar">
            <div className="segments diagnostic-topology-filters">
              {filters.map(({ key, label, test }) => (
                <button aria-pressed={filter === key} key={key} onClick={() => select(key)}>
                  {label} · {scoped.filter(test).length}
                </button>
              ))}
            </div>
            <SearchField label="搜索拓扑" placeholder="搜索管道、通道或数据源" value={search} onChange={setSearch} />
            <ResetFilters
              active={!!(search || pipeline) || filter !== 'all'}
              onReset={() => {
                setSearch('')
                select('all')
                if (pipeline) navigate('topology', '', view)
              }}
            />
            <span className="toolbar-space" />
            {user && accessible('pipelines', user.role, snapshot.roles) && (
              <a className="text-link" href={formatHash('pipelines', '')}>
                管理管道
                <ArrowRight size={15} />
              </a>
            )}
          </div>
          {error && (
            <p role="alert" className="form-error">
              {error}
            </p>
          )}
          {visible.length && graph ? (
            <>
              <div className="graph-stage">
                <Graph pipelines={visible} names={names} loops={loops} states={states} />
                {visible.some((p) => ['RUNNING', 'FULL_SYNC'].includes(states.get(p.id) ?? '')) && (
                  <FlowToggle paused={paused} onChange={setPaused} />
                )}
              </div>
              <p className="peer-note">点击连线可查看管道。动画表示同步中，实线同步表结构，橙色表示环路。</p>
            </>
          ) : visible.length ? (
            <ul className="diagnostic-topology-list">
              {visibleByAttention.map((p) => (
                <li key={p.id}>
                  <div>
                    <div className="diagnostic-actions">
                      <a className="text-link" href={pathTo(p)}>
                        {p.name}
                      </a>
                      <Badge value={states.get(p.id) ?? 'WAITING'} />
                      {attention.has(p.id) && <small className="diagnostic-error">需要处理</small>}
                    </div>
                    <div className="diagnostic-route">
                      <Database size={15} aria-hidden="true" />
                      <strong>{names.get(p.source_id!) ?? p.source_id ?? '源库待配置'}</strong>
                      <ArrowRight size={14} aria-label="同步至" />
                      <strong>{names.get(p.target_id!) ?? p.target_id ?? '目标库待配置'}</strong>
                    </div>
                    {attention.has(p.id) && views.get(p.id)?.message && (
                      <p className="diagnostic-excerpt diagnostic-error">{views.get(p.id)?.message}</p>
                    )}
                  </div>
                  <span className="diagnostic-route">
                    {loops.has(p.id) && (
                      <>
                        <Repeat2 size={15} aria-hidden="true" />
                          <span>同步环路</span>
                      </>
                    )}
                      <span>{p.parameters.sync_ddl ? '同步数据和表结构' : '仅同步数据'}</span>
                  </span>
                  {canReadLogs && (
                    <button
                      type="button"
                      className="text-link small"
                      onClick={() => navigate('logs', p.id, attention.has(p.id) ? 'errors' : 'history')}
                    >
                      {attention.has(p.id) ? '查看错误日志' : '查看日志'} <ArrowRight size={14} aria-hidden="true" />
                    </button>
                  )}
                </li>
              ))}
            </ul>
          ) : (
            <Empty
              message={pipelines.length ? '没有匹配的管道' : '尚未配置同步管道'}
              description={
                pipelines.length ? '尝试切换到全部或清除搜索关键词。' : '创建管道后，在此查看源库、目标库与同步方向。'
              }
            />
          )}
        </PageTabs>
      </section>
    </>
  )
}
