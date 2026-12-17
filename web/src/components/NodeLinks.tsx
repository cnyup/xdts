import { useState } from 'react'
import { ArrowRight, Network, Route as RouteIcon } from 'lucide-react'
import { useConsole } from '../store'
import { formatDate } from '../format'
import { text } from '../i18n'
import { referenceLabel } from '../schema'
import type { NodeReport } from '../stores/relayStore'
import { FilterSelect, ResetFilters, SearchField } from './Filters'
import { Badge, Empty } from './UI'
import type { TableColumn } from './UI'
import { PagedTable } from './Telemetry'

type LinkRow = {
  id: string
  origin: string
  target: string
  via?: string
  streams?: number
  rtt?: number
  received?: string
  from?: string
  mode: 'local' | 'direct' | 'relay' | 'idle' | 'unknown' | 'changing'
}

const modes = {
  direct: '直连',
  relay: '中继',
  local: '同一节点',
  idle: '未建连',
  unknown: '等待上报',
  changing: '两端记录不同',
}

export function NodeLinks({ reports, manager }: { reports: NodeReport[]; manager: string }) {
  const { snapshot, navigate } = useConsole()
  const [search, setSearch] = useState('')
  const [mode, setMode] = useState('')
  const term = search.trim().toLowerCase()
  const label = (id: string) => (id === manager ? '管理端' : referenceLabel(snapshot, 'nodes', id))
  const byNode = new Map(reports.map((r) => [r.node_id, r]))
  const rows: LinkRow[] = []
  for (const p of snapshot.pipelines) {
    for (const origin of p.select_nodes ?? [])
      for (const target of p.load_nodes ?? []) {
        const sourceReport = byNode.get(origin)
        const targetReport = byNode.get(target)
        const forward = sourceReport?.links.find((l) => l.peer_id === target)
        const reverse = targetReport?.links.find((l) => l.peer_id === origin)
        const link = forward ?? reverse
        const report = forward ? sourceReport : reverse ? targetReport : (sourceReport ?? targetReport)
        const conflict = forward && reverse && (forward.via ?? '') !== (reverse.via ?? '')
        const path: LinkRow = {
          id: p.id,
          origin,
          target,
          mode:
            origin === target
              ? 'local'
              : conflict
                ? 'changing'
                : link
                  ? link.via
                    ? 'relay'
                    : 'direct'
                  : report
                    ? 'idle'
                    : 'unknown',
        }
        if (report && path.mode !== 'local') {
          path.from = report.node_id
          path.received = report.received_at
        }
        if (link && !conflict) {
          path.via = link.via
          path.streams = link.streams
          path.rtt = link.rtt_us / 1000
        }
        rows.push(path)
      }
  }
  const filtered = rows.filter(
    (row) =>
      (!mode || row.mode === mode) &&
      [
        row.id,
        referenceLabel(snapshot, 'pipelines', row.id),
        row.origin,
        row.target,
        row.via,
        label(row.origin),
        label(row.target),
        row.via && label(row.via),
        modes[row.mode],
      ].some((s) => s?.toLowerCase().includes(term)),
  )
  const columns: TableColumn<LinkRow>[] = [
    {
      title: text.pipeline,
      render: (row) => (
        <button className="text-link" onClick={() => navigate('pipelines', row.id)}>
          {referenceLabel(snapshot, 'pipelines', row.id)}
        </button>
      ),
    },
    {
      title: '采集节点 → 写入节点',
      render: (row) => (
        <div className="peer-path">
          <span>{label(row.origin)}</span>
          {row.via && (
            <>
              <ArrowRight size={14} />
              <span className="peer-via">
                <RouteIcon size={14} />
                {label(row.via)}
              </span>
            </>
          )}
          <ArrowRight size={14} />
          <span>{label(row.target)}</span>
        </div>
      ),
    },
    {
      title: '连接方式',
      render: (row) =>
        ['direct', 'relay'].includes(row.mode) ? (
          <Badge value={row.mode} />
        ) : (
          <span className="muted">{modes[row.mode]}</span>
        ),
    },
    { title: '会话流数', render: (row) => row.streams ?? '—' },
    { title: 'RTT', render: (row) => (row.rtt === undefined ? '—' : row.rtt + ' ms') },
    {
      title: '最近上报',
      render: (row) =>
        row.received ? (
          <div className="entity-name">
            <span>{label(row.from!)}</span>
            <span>{formatDate(row.received)}</span>
          </div>
        ) : (
          '—'
        ),
    },
    {
      title: text.actions,
      render: (row) => (
        <button className="text-link" onClick={() => navigate('logs', row.id, 'etl')}>
          ETL 追踪
        </button>
      ),
    },
  ]
  return (
    <section className="panel">
      <div className="panel-heading">
        <h2>管道连接路径</h2>
        <span>按采集和写入节点配对展示。多条管道可以共享同一会话。</span>
      </div>
      <div className="table-toolbar">
        <SearchField label="搜索管道或节点" placeholder="搜索管道、节点或中继" value={search} onChange={setSearch} />
        <FilterSelect
          label="连接方式"
          value={mode}
          onChange={setMode}
          options={Object.entries(modes).map(([value, label]) => ({ value, label }))}
        />
        <ResetFilters
          active={!!(mode || search)}
          onReset={() => {
            setMode('')
            setSearch('')
          }}
        />
        <span className="toolbar-space" />
        <button className="text-link" onClick={() => navigate('topology')}>
          <Network size={15} />
          同步拓扑
        </button>
      </div>
      {filtered.length ? (
        <PagedTable
          rows={filtered}
          columns={columns}
          rowKey={(r) => JSON.stringify([r.id, r.origin, r.target])}
          resetKey={JSON.stringify([search, mode])}
        />
      ) : (
        <Empty
          message={rows.length ? text.noMatches : '暂无管道连接'}
          description={rows.length ? '请更改筛选条件。' : '为管道指定源端和目标端节点后可查看路径。'}
        />
      )}
      <p className="peer-note">
        数据节点约每 5 秒上报一次，15 秒未收到上报后不再沿用旧路径。未建连可能是管道空闲，连接状态不能证明数据已写入。
      </p>
    </section>
  )
}
