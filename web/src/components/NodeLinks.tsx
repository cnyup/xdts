import { useState } from 'react'
import { ArrowRight, Network, Route as RouteIcon } from 'lucide-react'
import { useConsole } from '../store'
import { formatDate, formatNumber } from '../format'
import { text } from '../i18n'
import { referenceLabel } from '../schema'
import type { NodeReport } from '../stores/relayStore'
import { FilterSelect, ResetFilters, SearchField } from './Filters'
import { Badge, Modal } from './UI'
import type { TableColumn } from './UI'
import { PagedTable } from './Telemetry'
import { DiagnosticContext } from './DiagnosticContext'
import { accessible } from '../navigation'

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
  changing: '两端上报不一致',
}

const linkKey = (row: LinkRow) => JSON.stringify([row.id, row.origin, row.target])

export function NodeLinks({ reports, manager }: { reports: NodeReport[]; manager: string }) {
  const { snapshot, navigate, filter: pipeline, user } = useConsole()
  const [search, setSearch] = useState('')
  const [mode, setMode] = useState('')
  const [selected, setSelected] = useState('')
  const canRead = (page: 'logs' | 'topology' | 'pipelines') => user && accessible(page, user.role, snapshot.roles)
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
  const filtered = rows
    .filter(
      (row) =>
        (!pipeline || pipeline === row.id) &&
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
    .toSorted((left, right) => Number(right.mode === 'changing') - Number(left.mode === 'changing'))
  const detail = rows.find((row) => linkKey(row) === selected)
  const columns: TableColumn<LinkRow>[] = [
    {
      title: text.pipeline,
      render: (row) =>
        canRead('pipelines') ? (
          <button className="text-link" onClick={() => navigate('pipelines', row.id)}>
            {referenceLabel(snapshot, 'pipelines', row.id)}
          </button>
        ) : (
          referenceLabel(snapshot, 'pipelines', row.id)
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
    {
      title: text.actions,
      render: (row) => (
        <div className="diagnostic-actions">
          <button className="text-link small" onClick={() => setSelected(linkKey(row))}>
            连接详情
          </button>
          {canRead('logs') && (
            <button className="text-link small" onClick={() => navigate('logs', row.id, 'etl')}>
              追踪批次
            </button>
          )}
        </div>
      ),
    },
  ]
  return (
    <>
      <DiagnosticContext pipeline={pipeline} page="transport" />
      <section className="panel">
        <div className="panel-heading">
          <h2>管道连接路径</h2>
          <span>查看实际经过的节点与中继</span>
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
            active={!!(mode || search || pipeline)}
            onReset={() => {
              setMode('')
              setSearch('')
              if (pipeline) navigate('transport')
            }}
          />
          <span className="toolbar-space" />
          {canRead('topology') && (
            <button className="text-link" onClick={() => navigate('topology', pipeline)}>
              <Network size={15} />
              同步拓扑
            </button>
          )}
        </div>
        <PagedTable
          rows={filtered}
          columns={columns}
          rowKey={linkKey}
          resetKey={JSON.stringify([search, mode, pipeline])}
          emptyMessage={rows.length ? '没有符合筛选条件的路径' : '暂无管道路径'}
          emptyDescription={
            rows.length ? '清除筛选可以查看其他节点的路径。' : '管道配置源和目标数据源后会显示两端节点。'
          }
        />
        {filtered.some((row) => row.mode === 'idle' || row.mode === 'changing') && (
          <p className="peer-note">空闲管道可能暂时没有连接。两端上报不一致时，稍后刷新可确认连接是否正在切换。</p>
        )}
      </section>
      {detail && (
        <Modal
          title="管道连接详情"
          description={referenceLabel(snapshot, 'pipelines', detail.id)}
          onClose={() => setSelected('')}
        >
          <div className="dialog-body">
            <dl className="entity-details">
              <div>
                <dt>采集节点</dt>
                <dd>{label(detail.origin)}</dd>
              </div>
              <div>
                <dt>写入节点</dt>
                <dd>{label(detail.target)}</dd>
              </div>
              <div>
                <dt>连接方式</dt>
                <dd>{modes[detail.mode]}</dd>
              </div>
              {detail.via && (
                <div>
                  <dt>中继节点</dt>
                  <dd>{label(detail.via)}</dd>
                </div>
              )}
              <div>
                <dt>活跃数据流</dt>
                <dd>{detail.streams ?? '—'}</dd>
              </div>
              <div>
                <dt>网络往返延迟</dt>
                <dd>{detail.rtt === undefined ? '—' : `${formatNumber(detail.rtt)} ms`}</dd>
              </div>
              <div>
                <dt>上报节点</dt>
                <dd>{detail.from ? label(detail.from) : '—'}</dd>
              </div>
              <div>
                <dt>最近上报</dt>
                <dd>{formatDate(detail.received ?? '')}</dd>
              </div>
            </dl>
          </div>
        </Modal>
      )}
    </>
  )
}
