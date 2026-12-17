import { useState } from 'react'
import { ArrowUpRight, RefreshCw } from 'lucide-react'
import { useConsole } from '../store'
import { formatDate } from '../format'
import type { LogRecord } from '../model'
import { referenceLabel } from '../schema'
import { useHistoryQuery } from '../history'
import { Modal, Pagination } from './UI'

const stages: Record<string, string> = {
  extract: '采集与过滤',
  dispatch: '投递入队',
  transform: '目标转换',
  load: '目标写入',
  checkpoint: '位点保存',
  transform_journal: '转换记录',
  load_journal: '写入记录',
}
const outcomes: Record<string, string> = {
  started: '开始',
  completed: '完成',
  queued: '已入队',
  saved: '已保存',
  failed: '失败',
  replayed: '复用已存结果',
}

function phase(log: LogRecord) {
  const f = log.fields ?? {}
  return f.dry_run === 'true' ? '写入试运行' : Object.hasOwn(stages, f.stage ?? '') ? stages[f.stage!] : f.stage
}

function elapsed(us?: string) {
  if (!us || !Number.isFinite(Number(us))) return '—'
  return +us < 1000 ? us + ' μs' : (+us / 1000).toLocaleString('zh-CN') + ' ms'
}

export function BatchButton({ log, onOpen }: { log: LogRecord; onOpen: () => void }) {
  const id = log.fields?.batch_id
  if (!id || !log.pipeline_id || log.fields?.component !== 'etl') return null
  return (
    <button
      type="button"
      className="text-link small batch-link"
      title={id}
      aria-label={'追踪批次 ' + id}
      onClick={onOpen}
    >
      <span className="mono">{id.length > 16 ? id.slice(0, 12) + '…' : id}</span>
      <ArrowUpRight size={14} />
    </button>
  )
}

export function TraceResult({ log }: { log: LogRecord }) {
  const outcome = log.fields?.outcome ?? ''
  return (
    <span className="trace-result" data-outcome={outcome}>
      {Object.hasOwn(outcomes, outcome) ? outcomes[outcome] : outcome}
    </span>
  )
}

export function TraceStage({ log }: { log: LogRecord }) {
  return (
    <span className="trace-stage">
      {phase(log)} <TraceResult log={log} />
    </span>
  )
}

export function TraceCounts({ log }: { log: LogRecord }) {
  const f = log.fields ?? {}
  const result = f.output_events
  return result != null ? (
    <span className="mono nowrap">
      {f.input_events ?? '—'} → {result}
    </span>
  ) : (
    '—'
  )
}

export function TraceDuration({ log }: { log: LogRecord }) {
  return elapsed(log.fields?.elapsed_us)
}

export function BatchTrace({ log, onClose }: { log: LogRecord; onClose: () => void }) {
  const snapshot = useConsole((s) => s.snapshot)
  const [refresh, setRefresh] = useState(0)
  const batchID = log.fields!.batch_id!
  // 追踪抽屉跨时间和节点查询完整批次，不沿用列表的范围筛选。
  const history = useHistoryQuery<LogRecord>(
    'logs',
    true,
    { active: true, error: '', key: 'batch' },
    {
      pipeline_id: log.pipeline_id,
      batch_id: batchID,
    },
    refresh,
  )
  const rows = history.rows.toReversed()
  const node = (id: string) => referenceLabel(snapshot, 'nodes', id)
  return (
    <Modal
      drawer
      title="ETL 批次追踪"
      description={referenceLabel(snapshot, 'pipelines', log.pipeline_id)}
      onClose={onClose}
    >
      <div className="dialog-body">
        <div className="trace-summary">
          <span>批次 ID</span>
          <strong className="mono wrap">{batchID}</strong>
          <button
            type="button"
            className="text-link small"
            disabled={history.loading}
            onClick={() => {
              history.onPage(0)
              setRefresh((v) => v + 1)
            }}
          >
            <RefreshCw size={14} />
            刷新追踪
          </button>
        </div>
        <p className="trace-caption">
          按管道和批次跨节点查询，显示保留期内的记录。时间来自各节点，部分日志可能尚未上报。
        </p>
        {history.error && (
          <p role="alert" className="form-error">
            {history.error}
          </p>
        )}
        {history.loading && <p role="status">正在读取批次记录…</p>}
        {!history.loading && !history.error && !rows.length && <p className="callout">尚无历史记录，请稍后刷新。</p>}
        <ol className="trace-timeline">
          {rows.map((row) => {
            const f = row.fields ?? {}
            return (
              <li key={row.id} data-outcome={f.outcome}>
                <header>
                  <TraceStage log={row} />
                  <time dateTime={row.at} title={row.at}>
                    {formatDate(row.at)}
                  </time>
                </header>
                <div className="trace-meta">
                  <strong>{node(row.node_id)}</strong>
                  {f.attempt && <span>第 {f.attempt} 次</span>}
                  {f.elapsed_us && <span>耗时 {elapsed(f.elapsed_us)}</span>}
                  {f.output_events != null && (
                    <span>
                      事件 <TraceCounts log={row} />
                    </span>
                  )}
                  {f.skipped && f.skipped !== '0' && <span>跳过 {f.skipped}</span>}
                  {f.loop_filtered && f.loop_filtered !== '0' && <span>回环过滤 {f.loop_filtered}</span>}
                  {f.queue_delay_ms && <span>队列 {f.queue_delay_ms} ms</span>}
                  {f.apply_delay_ms && <span>应用 {f.apply_delay_ms} ms</span>}
                </div>
                {f.error_code && <p className="form-error mono">{f.error_code}</p>}
                {f.binlog_file && (
                  <p className="mono wrap">
                    {f.binlog_file}:{f.binlog_pos}
                  </p>
                )}
                {f.gtid_set && (
                  <details>
                    <summary>GTID 集合</summary>
                    <code className="mono wrap">{f.gtid_set}</code>
                  </details>
                )}
                {f.gtid_set_bytes && <p>GTID 集合较长，仅记录大小 {f.gtid_set_bytes} B</p>}
                {f.command_id && <p className="mono wrap">命令 {f.command_id}</p>}
              </li>
            )
          })}
        </ol>
        {history.total > history.size && (
          <>
            <p className="trace-caption">本页按时间升序排列，下一页可查看更早记录。</p>
            <Pagination
              total={history.total}
              page={history.page}
              pageSize={history.size}
              onPage={history.onPage}
              onPageSize={history.onSize}
            />
          </>
        )}
      </div>
    </Modal>
  )
}
