import { formatNumber } from '../format'
import { text } from '../i18n'
import type { Command } from '../model'

export function FullSyncProgress({ command }: { command: Command }) {
  const progress = command.full_sync
  if (!progress) return null
  const stage = text.fullSyncStages[progress.stage] ?? progress.stage
  const max = Math.max(progress.total_batches, 1)
  // 扫描结束前无法确定总批次，进度条保持不确定状态。
  const streaming = progress.stage === 'STREAMING'
  const value = progress.stage === 'SCANNING' || streaming ? undefined : progress.stage === 'COMPLETED' ? max : Math.min(Math.max(progress.completed_batches, 0), max)
  const completed = command.status.toUpperCase() === 'SUCCEEDED' && progress.stage === 'COMPLETED'
  const position = command.position
  const remaining = Math.max(0, progress.scanned_rows - progress.loaded_rows)
  const inProgress = ['PENDING', 'SENT', 'RUNNING'].includes(command.status.toUpperCase())
  return <div className="full-sync-progress"><strong>{stage}</strong><progress aria-label={text.fullSyncProgress} max={max} value={value} /><dl>
    <div><dt>{text.fullSyncScanned}</dt><dd>{formatNumber(progress.scanned_rows)}</dd></div>
    <div><dt>{text.fullSyncLoaded}</dt><dd>{formatNumber(progress.loaded_rows)}</dd></div>
    {!!progress.estimated_rows && <div><dt>预计总行数</dt><dd>{formatNumber(progress.estimated_rows)}</dd></div>}
    {inProgress && <div><dt>已扫描未载入</dt><dd>{formatNumber(remaining)}</dd></div>}
    {inProgress && progress.total_batches > progress.completed_batches && <div><dt>待完成批次</dt><dd>{formatNumber(Math.max(0, progress.total_batches - progress.completed_batches))}</dd></div>}
    <div><dt>{text.fullSyncBatches}</dt><dd>{streaming ? formatNumber(progress.completed_batches) : `${formatNumber(progress.completed_batches)} / ${formatNumber(progress.total_batches)}`}</dd></div>
  </dl>{completed && position && (position.file || position.gtid) && <div className="full-sync-position"><p>{text.fullSyncResume}</p><span>{text.fullSyncStart}</span><code>{position.file ? `${position.file}:${position.offset}` : ''}{position.file && position.gtid ? ' · ' : ''}{position.gtid ?? ''}</code></div>}</div>
}
