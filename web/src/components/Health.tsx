import { accessible } from '../navigation'
import { ArrowRight, Database } from 'lucide-react'
import { useConsole } from '../store'
import { formatDate } from '../format'
import { activeCommand, latencyLabels, pipelineNextAction, sampleText } from '../operations'
import type { Dimension, PipelineView } from '../operations'
import type { Page } from '../model'
import { Badge } from './UI'
import { referenceLabel } from '../schema'
import { FullSyncSummary } from './FullSyncProgress'

export function Direction({ row }: { row: PipelineView }) {
  const { snapshot, navigate, user } = useConsole()
  function endpoint(id?: string) {
    const source = snapshot.sources.find((item) => item.id === id)
    return source && user && accessible('sources', user.role, snapshot.roles) ? (
      <button
        className="endpoint"
        title={referenceLabel(snapshot, 'sources', source.id)}
        onClick={() => navigate('sources', source.id, 'details')}
      >
        <Database size={14} />
        <span>{source.name}</span>
      </button>
    ) : (
      <span className="muted" title={id}>{source?.name ?? (id ? '数据源不可见' : '待配置')}</span>
    )
  }
  return (
    <div className="direction">
      {endpoint(row.pipeline.source_id)}
      <ArrowRight size={15} />
      {endpoint(row.pipeline.target_id)}
    </div>
  )
}

export function PipelineState({ row }: { row: PipelineView }) {
  return (
    <span className="pipe-status" title={row.message}>
      <Badge value={row.state} />
      {row.alarms > 0 && <small>{row.alarms} 条告警</small>}
    </span>
  )
}

export function Delay({ row, dimension }: { row: PipelineView; dimension: Dimension }) {
  const sample = row.samples[dimension]
  return (
    <span className="sample" title={sample ? '最近采样 ' + formatDate(sample.at) : '暂无采样'}>
      {sampleText(sample, dimension)}
    </span>
  )
}

export function PipelineInspector({ row }: { row: PipelineView }) {
  const { user, snapshot, navigate } = useConsole()
  const id = row.pipeline.id
  const readable = (page: Page) => !!user && accessible(page, user.role, snapshot.roles)
  const next = pipelineNextAction(row, snapshot, readable) ?? (readable('metrics')
    ? { page: 'metrics' as const, label: '查看同步指标', filter: id, view: '' }
    : undefined)
  const diagnosticPages = [
    ['logs', '节点日志'],
    ['positions', '同步位点'],
    ['commands', '命令记录'],
    ['metrics', '同步指标'],
    ['consistency_checks', '一致性检查'],
    ['fullsync', '全量进度'],
  ] as const
  const diagnostics = diagnosticPages.filter(([page]) => readable(page) && page !== next?.page)
  return (
    <div className="inspection">
      <div className="flex flex-wrap gap-3 items-center">
        <Direction row={row} />
        <PipelineState row={row} />
      </div>
      <div className="inspection-next">
        <div className="inspection-delay">
          <small>写入延迟</small>
          <Delay row={row} dimension="apply" />
        </div>
        {next && (
          <button className="button secondary small" onClick={() => navigate(next.page, next.filter, next.view)}>
            {next.label}<ArrowRight size={14} aria-hidden="true" />
          </button>
        )}
      </div>
      {row.message && <p className="form-error wrap">{row.message}</p>}
      {row.sync && activeCommand(row.sync) && <FullSyncSummary command={row.sync} />}
      {row.configuration.length > 0 && (
        <details className="pipeline-configuration">
          <summary>节点配置进度</summary>
          <ul>
            {row.configuration.map((status) => (
              <li key={status.node_id}>
                <span>{referenceLabel(snapshot, 'nodes', status.node_id)}</span>
                <Badge value={status.status} />
                <small>期望版本 {status.desired_config_revision || '—'} · 已应用 {status.applied_config_revision || '—'}</small>
                {status.message && status.message !== row.message && <small>{status.message}</small>}
                {status.blocking_batch_id && <small>阻塞批次 <code className="mono wrap">{status.blocking_batch_id}</code></small>}
              </li>
            ))}
          </ul>
        </details>
      )}
      <details className="pipeline-configuration">
        <summary>排查与检查工具</summary>
        <div className="readings">
          {(['gap', 'queue'] as const).map((dimension) => (
            <div key={dimension}>
              <small>{latencyLabels[dimension]}</small>
              <Delay row={row} dimension={dimension} />
            </div>
          ))}
        </div>
        <div className="inspection-links">
          {diagnostics.map(([page, label]) => (
            <button key={page} className="text-link" onClick={() => navigate(page, id)}>{label}</button>
          ))}
          {readable('logs') && (
            <button className="text-link" onClick={() => navigate('logs', id, 'etl')}>追踪同步批次</button>
          )}
        </div>
      </details>
    </div>
  )
}
