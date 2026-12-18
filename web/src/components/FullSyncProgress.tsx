import { formatNumber } from '../format'
import { text } from '../i18n'
import type { Command, Position } from '../model'

function positionText(position?: Position) {
  return [position?.file && `${position.file}:${position.offset}`, position?.gtid].filter(Boolean).join(' · ')
}

export function FullSyncSummary({ command }: { command: Command }) {
  const progress = command.full_sync
  if (!progress) return null
  return (
    <span className="wrap">
      {text.fullSyncStages[progress.stage] ?? progress.stage} · 已写入 {formatNumber(progress.loaded_rows)} 行
    </span>
  )
}

export function FullSyncProgress({ command }: { command: Command }) {
  const progress = command.full_sync
  if (!progress) return null
  const stage = text.fullSyncStages[progress.stage] ?? progress.stage
  const max = Math.max(progress.total_batches, 1)
  const streaming = progress.stage === 'STREAMING'
  const replaying = progress.stage === 'REPLAYING'
  // 扫描与回放的剩余工作量无法用已完成扫描批次表示。
  const value = progress.stage === 'SCANNING' || streaming || replaying
    ? undefined
    : progress.stage === 'COMPLETED' ? max : Math.min(Math.max(progress.completed_batches, 0), max)
  const status = command.status.toUpperCase()
  const completed = status === 'SUCCEEDED' && progress.stage === 'COMPLETED'
  const inProgress = ['PENDING', 'SENT', 'RUNNING'].includes(status)
  const position = positionText(command.position)
  const replayRead = positionText(progress.replay_read)
  const replayApplied = positionText(progress.replay_applied)
  const showReplay = replaying || progress.replay_goal || replayRead || replayApplied || progress.blocking_batch_id
  return (
    <div className="full-sync-progress">
      <strong>{stage}</strong>
      <progress aria-label={text.fullSyncProgress} max={max} value={value} />
      <dl>
        <div><dt>{text.fullSyncScanned}</dt><dd>{formatNumber(progress.scanned_rows)}</dd></div>
        <div><dt>{text.fullSyncLoaded}</dt><dd>{formatNumber(progress.loaded_rows)}</dd></div>
        {!!progress.estimated_rows && <div><dt>预计总行数</dt><dd>{formatNumber(progress.estimated_rows)}</dd></div>}
        {inProgress && !replaying && (
          <div><dt>已扫描未载入</dt><dd>{formatNumber(Math.max(0, progress.scanned_rows - progress.loaded_rows))}</dd></div>
        )}
        {inProgress && !replaying && progress.total_batches > progress.completed_batches && (
          <div><dt>待完成批次</dt><dd>{formatNumber(progress.total_batches - progress.completed_batches)}</dd></div>
        )}
        <div>
          <dt>{text.fullSyncBatches}</dt>
          <dd>{streaming ? formatNumber(progress.completed_batches) : `${formatNumber(progress.completed_batches)} / ${formatNumber(progress.total_batches)}`}</dd>
        </div>
      </dl>
      {showReplay && (
        <dl className="full-sync-position full-sync-replay">
          <div><dt>{text.fullSyncReplayGoal}</dt><dd><code>{progress.replay_goal || '—'}</code></dd></div>
          <div><dt>{text.fullSyncReplayRead}</dt><dd><code>{replayRead || '—'}</code></dd></div>
          <div><dt>{text.fullSyncReplayApplied}</dt><dd><code>{replayApplied || '—'}</code></dd></div>
          {progress.blocking_batch_id && (
            <div><dt>{text.fullSyncBlockingBatch}</dt><dd><code>{progress.blocking_batch_id}</code></dd></div>
          )}
        </dl>
      )}
      {completed && position && (
        <div className="full-sync-position">
          {command.full_sync_completion !== 'START_INCREMENTAL' && <p>{text.fullSyncResume}</p>}
          <span>{text.fullSyncStart}</span>
          <code>{position}</code>
        </div>
      )}
    </div>
  )
}
