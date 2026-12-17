import { useMemo, useState } from 'react'
import { useConsole } from '../store'
import { accessible } from '../navigation'
import { Link } from 'react-router-dom'
import { ArrowRight, Database, Repeat2 } from 'lucide-react'
import { BarChart, Bar, XAxis, YAxis, Tooltip } from 'recharts'
import type { Pipeline, Snapshot } from '../model'
import { analyzeTopology } from '../topology'
import { useTopology } from '../stores/topologyStore'
import { FlowPath, FlowToggle } from './FlowPath'
import { SearchField, ResetFilters } from './Filters'
import { pipelineViews } from '../operations'
import { text } from '../i18n'
import { Empty } from './UI'

const pathTo = (pipeline: Pipeline) => '/pipelines?filter=' + encodeURIComponent(pipeline.id)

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
            <Link key={p.id} to={pathTo(p)} aria-label={'查看管道 ' + p.name}>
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
            </Link>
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
            <Link key={id} to={'/sources?filter=' + encodeURIComponent(id)} aria-label={'数据源 ' + name}>
              {card}
            </Link>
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
  const [paused, setPaused] = useState(false)
  const states = new Map([...pipelineViews(snapshot)].map(([id, row]) => [id, row.state]))
  const { filter, select } = useTopology()
  const [search, setSearch] = useState('')
  const { loops, error } = useMemo(() => analyzeTopology(pipelines), [pipelines])
  const names = new Map(sources.map((s) => [s.id, s.name]))
  const term = search.toLowerCase().trim()
  const visible = pipelines.filter(
    (p) =>
      (filter === 'all' || (filter === 'loop' ? loops.has(p.id) : p.parameters.sync_ddl)) &&
      [
        p.name,
        p.id,
        p.source_id,
        p.target_id,
        names.get(p.source_id!),
        names.get(p.target_id!),
        snapshot.channels.find((c) => c.id === p.channel_id)?.name,
      ].some((name) => name?.toLowerCase().includes(term)),
  )
  const counts = [
    { name: '全部', value: pipelines.length },
    { name: '环内', value: loops.size },
    { name: '传递 DDL', value: pipelines.filter((p) => p.parameters.sync_ddl).length },
  ]
  return (
    <section className={paused ? 'panel flow-paused' : 'panel'}>
      <div className="table-toolbar">
        <div className="segments">
          {(['all', 'loop', 'ddl'] as const).map((key, index) => (
            <button aria-pressed={filter === key} key={key} onClick={() => select(key)}>
              {counts[index]!.name} · {counts[index]!.value}
            </button>
          ))}
        </div>
        <SearchField label="搜索拓扑" placeholder="搜索管道、通道或数据源" value={search} onChange={setSearch} />
        <ResetFilters
          active={!!search || filter !== 'all'}
          onReset={() => {
            setSearch('')
            select('all')
          }}
        />
        <span className="toolbar-space" />
        <Link className="text-link" to="/pipelines">
          管理管道
          <ArrowRight size={15} />
        </Link>
      </div>
      {error && (
        <p role="alert" className="form-error">
          {error}
        </p>
      )}
      {visible.length ? (
        <>
          <div className="graph-stage">
            <Graph pipelines={visible} names={names} loops={loops} states={states} />
            {visible.some((p) => ['RUNNING', 'FULL_SYNC'].includes(states.get(p.id) ?? '')) && (
              <FlowToggle paused={paused} onChange={setPaused} />
            )}
          </div>
          <div className="panel-heading">
            <h2>管道路径</h2>
            <span className="muted">
              流动表示管道运行中或全量同步中。实线包含 DDL，虚线仅传递 DML，橙色表示环内管道。
            </span>
          </div>
          <ul className="topology-list">
            {visible.map((p) => (
              <li key={p.id}>
                <span>
                  <Database size={16} />
                  {names.get(p.source_id!) ?? p.source_id}
                </span>
                <div>
                  <Link className="text-link" to={pathTo(p)}>
                    {p.name}
                  </Link>
                  <small>
                    {loops.has(p.id) && <Repeat2 size={14} aria-label="环内" />}
                    {text.states[states.get(p.id) ?? 'WAITING']} · {p.parameters.sync_ddl ? 'DML + DDL' : 'DML'}{' '}
                    <ArrowRight size={16} />
                  </small>
                </div>
                <span>
                  {names.get(p.target_id!) ?? p.target_id}
                  <Database size={16} />
                </span>
              </li>
            ))}
          </ul>
          <div className="panel-heading">
            <div>
              <strong>拓扑统计</strong>
              <p className="muted text-xs mt-2">环内依赖事务级回环过滤，DDL 路径不能成环。</p>
            </div>
            <BarChart width={238} height={92} data={counts} layout="vertical">
              <XAxis type="number" hide allowDecimals={false} />
              <YAxis type="category" dataKey="name" width={66} axisLine={false} tickLine={false} fontSize={12} />
              <Tooltip />
              <Bar dataKey="value" name="管道数" fill="#087866" radius={3} isAnimationActive={false} />
            </BarChart>
          </div>
        </>
      ) : (
        <Empty
          message={pipelines.length ? '没有匹配的管道' : '尚未配置同步管道'}
          description={
            pipelines.length ? '尝试切换到全部或清除搜索关键词。' : '创建管道后，在此查看源库、目标库与同步方向。'
          }
        />
      )}
    </section>
  )
}
