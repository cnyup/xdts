import { accessible } from '../navigation'
import { ArrowRight, Database } from 'lucide-react'
import { useConsole } from '../store'
import { formatDate } from '../format'
import { activeCommand, latencyLabels, sampleText } from '../operations'
import type { Dimension, PipelineView } from '../operations'
import { Badge } from './UI'
import { referenceLabel } from '../schema'
import { FullSyncProgress } from './FullSyncProgress'

export function Direction({ row }: { row: PipelineView }) {
  const { snapshot, navigate, user } = useConsole()
  function endpoint(id?: string) {
    const source = snapshot.sources.find((item) => item.id === id)
    return source && user && accessible('sources', user.role, snapshot.roles) ? (
      <button
        className="endpoint"
        title={referenceLabel(snapshot, 'sources', source.id)}
        onClick={() => navigate('sources', source.id)}
      >
        <Database size={14} />
        <span>{source.name}</span>
      </button>
    ) : (
      <span className="muted">{id || '待配置'}</span>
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
  return (
    <div className="inspection">
      <div className="flex flex-wrap gap-3 items-center">
        <Direction row={row} />
        <PipelineState row={row} />
      </div>
      <div className="readings">
        {(Object.keys(latencyLabels) as Dimension[]).map((dimension) => (
          <div key={dimension}>
            <small>{latencyLabels[dimension]}</small>
            <Delay row={row} dimension={dimension} />
          </div>
        ))}
      </div>
      {row.message && <p className="form-error">{row.message}</p>}
      {row.sync && activeCommand(row.sync) && <FullSyncProgress command={row.sync} />}
      {row.configuration.length > 0 && (
        <section className="pipeline-configuration" aria-label="节点配置进度">
          <strong>节点配置进度</strong>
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
        </section>
      )}
      <div className="inspection-links">
        {(['metrics', 'logs', 'positions', 'commands', 'consistency_checks', 'fullsync'] as const).map(
          (page, i) =>
            user &&
            accessible(page, user.role, snapshot.roles) && (
              <button key={page} className="text-link" onClick={() => navigate(page, id)}>
                {['指标', '日志', '位点', '命令', '一致性检查', '全量进度'][i]}
              </button>
            ),
        )}
        {user && accessible('logs', user.role, snapshot.roles) && (
          <button className="text-link" onClick={() => navigate('logs', id, 'etl')}>
            ETL 追踪
          </button>
        )}
      </div>
    </div>
  )
}
