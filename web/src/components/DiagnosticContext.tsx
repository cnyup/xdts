import { useMemo } from 'react'
import { ArrowRight, ArrowUpRight } from 'lucide-react'
import type { Page } from '../model'
import { accessible } from '../navigation'
import { needsAttention, pipelineViews } from '../operations'
import { useConsole } from '../store'
import { Badge } from './UI'
import '../styles/diagnostics.css'

type Destination = [page: Page, label: string, view?: string]

const destinations = {
  logs: [
    ['positions', '核对同步位点'],
    ['commands', '查看命令结果'],
    ['transport', '检查节点连接'],
  ],
  positions: [
    ['logs', '查看错误日志', 'errors'],
    ['metrics', '查看延迟'],
    ['commands', '查看命令结果'],
  ],
  metrics: [
    ['logs', '查看错误日志', 'errors'],
    ['positions', '核对同步位点'],
    ['transport', '检查节点连接'],
  ],
  commands: [
    ['logs', '查看错误日志', 'errors'],
    ['positions', '核对同步位点'],
  ],
  transport: [
    ['logs', '查看错误日志', 'errors'],
    ['topology', '查看同步拓扑'],
  ],
  topology: [
    ['logs', '查看错误日志', 'errors'],
    ['transport', '检查节点连接'],
  ],
} satisfies Record<string, Destination[]>

export function DiagnosticContext({ pipeline, page }: { pipeline: string; page: keyof typeof destinations }) {
  const { snapshot, user, navigate } = useConsole()
  const row = useMemo(() => (pipeline ? pipelineViews(snapshot).get(pipeline) : undefined), [snapshot, pipeline])
  if (!user || !row) return null
  const source = (id?: string) => snapshot.sources.find((candidate) => candidate.id === id)?.name ?? id
  const { source_id, target_id } = row.pipeline
  const allowed = (target: Page) => accessible(target, user.role, snapshot.roles)
  return (
    <section className="panel diagnostic-context" aria-label="当前排查管道">
      <div className="diagnostic-identity">
        <div>
          {allowed('pipelines') ? (
            <button type="button" className="text-link" onClick={() => navigate('pipelines', pipeline)}>
              {row.pipeline.name}
              <ArrowUpRight size={14} aria-hidden="true" />
            </button>
          ) : (
            <strong>{row.pipeline.name}</strong>
          )}
          {(source_id || target_id) && (
            <p>
              <span>{source(source_id) || '未配置'}</span>
              <ArrowRight size={14} aria-label="同步至" />
              <span>{source(target_id) || '未配置'}</span>
            </p>
          )}
        </div>
        <Badge value={row.state} />
      </div>
      {row.message && needsAttention(row) && <p className="diagnostic-reason">{row.message}</p>}
      {destinations[page]?.some(([target]) => allowed(target)) && (
        <div className="diagnostic-links">
          {destinations[page]!.filter(([target]) => allowed(target)).map(([target, label, view]) => (
            <button
              type="button"
              key={target}
              className="button secondary small"
              onClick={() => navigate(target, pipeline, view)}
            >
              {label}
              <ArrowRight size={14} aria-hidden="true" />
            </button>
          ))}
        </div>
      )}
    </section>
  )
}
