import { useRef, useState } from 'react'
import { ArrowRight } from 'lucide-react'
import { FilterSelect, ResetFilters, SearchField } from './Filters'
import { accessible } from '../navigation'
import { canWrite } from '../model'
import type { CommandAction, Node, Page } from '../model'
import { activeCommand, pipelineViews } from '../operations'
import type { PipelineView } from '../operations'
import { pipelineSelectNode } from '../selectors'
import { useConsole } from '../store'
import { formatDate } from '../format'
import { Badge, Empty, Modal } from './UI'
import type { TableColumn } from './UI'
import { PagedTable } from './Telemetry'
import { CommandEditor } from './CommandEditor'
import { FullSyncProgress, FullSyncSummary } from './FullSyncProgress'
import { Direction } from './Health'
import { PageTabs } from './PageTabs'
import '../styles/task-actions.css'

function runState({ sync }: PipelineView) {
  if (!sync) return 'unstarted'
  if (activeCommand(sync)) return 'running'
  return sync.status.toUpperCase() === 'SUCCEEDED' ? 'done' : 'failed'
}

const stateOrder = { running: 0, failed: 1, unstarted: 2, done: 3 }

export function FullSyncPage() {
  const { snapshot, filter, view, navigate, user, busy } = useConsole()
  const [pipeline, setPipeline] = useState(filter)
  const [search, setSearch] = useState('')
  const [command, setCommand] = useState<{ node: Node; action: CommandAction; pipeline: string }>()
  const [detailID, showDetails] = useState('')
  const detailTrigger = useRef<HTMLButtonElement>(null)
  const sources = new Map(snapshot.sources.map((source) => [source.id, source.name]))
  const term = search.trim().toLowerCase()
  const rows = [...pipelineViews(snapshot).values()]
  const current = rows.find((row) => row.pipeline.id === detailID)
  const permitted = (page: Page) => !!user && accessible(page, user.role, snapshot.roles)
  const writable = canWrite(user, 'fullsync', snapshot.roles)
  const tabs: [string, string][] = [
    ['all', '全部管道'],
    ['running', '进行中'],
    ['failed', '待重试'],
    ['unstarted', '尚未全量'],
    ['done', '已完成'],
  ]
  const status = tabs.some(([key]) => key === view) ? view : 'all'
  const matching = rows
    .filter(
      (row) =>
        (!pipeline || row.pipeline.id === pipeline) &&
        [
          row.pipeline.name,
          row.pipeline.id,
          row.channel?.name,
          sources.get(row.pipeline.source_id ?? ''),
          sources.get(row.pipeline.target_id ?? ''),
        ].some((name) => name?.toLowerCase().includes(term)),
    )
    .sort((a, b) => stateOrder[runState(a)] - stateOrder[runState(b)])
  const counts = { running: 0, failed: 0, unstarted: 0, done: 0 }
  for (const row of matching) counts[runState(row)]++
  const filtered = status === 'all' ? matching : matching.filter((row) => runState(row) === status)
  const columns: TableColumn<PipelineView>[] = [
    {
      title: '同步管道',
      render: (row) => (
        <div className="entity-name">
          {permitted('pipelines')
            ? <button className="text-link" onClick={() => navigate('pipelines', row.pipeline.id)}>{row.pipeline.name}</button>
            : <strong>{row.pipeline.name}</strong>}
          {row.channel?.name && <span>{row.channel.name}</span>}
          <Direction row={row} />
        </div>
      ),
    },
    {
      title: '最近执行',
      render: (row) => row.sync ? (
        <div className="entity-name">
          <Badge value={row.sync.status} />
          <FullSyncSummary command={row.sync} />
          <span>{formatDate(row.sync.completed_at || row.sync.at)}</span>
          <button className="text-link small" type="button" aria-haspopup="dialog" onClick={(event) => {
            detailTrigger.current = event.currentTarget
            showDetails(row.pipeline.id)
          }}>查看执行详情</button>
        </div>
      ) : <span className="muted">尚未全量</span>,
    },
    {
      title: '下一步',
      render: (row) => {
        const node = pipelineSelectNode(snapshot, row.pipeline.id)
        const state = runState(row)
        const active = state === 'running'
        const paused = row.channel?.status === 'PAUSE' || row.channel?.status === 'STOP'
        const ready = !!node && (active || (row.channel?.status !== 'START' && row.pipeline.parameters.conflict_policy === 'UPSERT'))
        const reason = !node
          ? '请为源数据源绑定已启用的节点。'
          : !row.channel
            ? '该管道没有可用的通道。'
            : row.channel.status === 'START'
              ? '暂停通道后即可执行全量。'
              : '全量同步要求使用 UPSERT 写入策略。'
        return (
          <div className="entity-name">
            <div className="row-actions">
              {writable && ready && (
                <button
                  className={'button small ' + (active || state === 'done' ? 'secondary' : 'primary')}
                  disabled={busy}
                  onClick={() =>
                    setCommand({ node, action: active ? 'cancel-full-sync' : 'full-sync', pipeline: row.pipeline.id })
                  }
                >
                  {active ? '取消全量' : state === 'failed' ? '重试全量' : state === 'done' ? '再次全量' : '开始全量'}
                </button>
              )}
              {writable && node && !active && state !== 'done' && row.channel?.status === 'START' && permitted('channels') && (
                <button className="button secondary small" onClick={() => navigate('channels', row.pipeline.channel_id)}>
                  管理运行中的通道 <ArrowRight size={14} aria-hidden="true" />
                </button>
              )}
              {state === 'done' && paused && permitted('channels') && (
                <button className="button primary small" onClick={() => navigate('channels', row.pipeline.channel_id)}>
                  {canWrite(user, 'channels', snapshot.roles) ? '前往通道启动增量' : '查看通道'}
                </button>
              )}
              {state === 'done' && permitted('consistency_checks') && (
                <button className="text-link" onClick={() => navigate('consistency_checks', row.pipeline.id)}>检查数据一致性</button>
              )}
            </div>
            {writable && !ready && !(state === 'done' && row.channel?.status === 'START') && <span className="wrap">{reason}</span>}
            {state === 'done' && row.channel?.status === 'START' && <span>通道已启动</span>}
          </div>
        )
      },
    },
  ]
  return (
    <section className="panel task-panel">
      {rows.length === 0 ? (
        <div className="task-empty">
          <Empty message="还没有可全量同步的管道" description="选好源和目标数据源及库表映射后，即可在这里执行全量同步。" />
          {permitted('pipelines') && <button className="button primary" onClick={() => navigate('pipelines')}>前往同步管道</button>}
        </div>
      ) : (
        <PageTabs
          page="fullsync"
          label="全量执行状态"
          value={status}
          tabs={tabs.map(([key, label]) => [
            key,
            label + ' ' + (key === 'all' ? matching.length : counts[key as keyof typeof counts]),
          ])}
        >
          <div className="table-toolbar">
            <SearchField label="搜索管道" placeholder="搜索管道、通道或数据源" value={search} onChange={setSearch} />
            {(pipeline || snapshot.pipelines.length > 1) && <FilterSelect
              label="管道"
              value={pipeline}
              options={snapshot.pipelines.map((p) => ({ value: p.id, label: p.name }))}
              onChange={setPipeline}
            />}
            <ResetFilters active={!!(search || pipeline)} onReset={() => { setSearch(''); setPipeline('') }} />
          </div>
          {filtered.length ? (
            <PagedTable
              columns={columns}
              rows={filtered}
              rowKey={(row) => row.pipeline.id}
              resetKey={JSON.stringify([status, pipeline, search])}
            />
          ) : <Empty message="没有符合条件的管道" description="切换执行状态或调整搜索条件。" />}
        </PageTabs>
      )}
      {current?.sync && (
        <Modal
          title="全量执行详情"
          description={current.pipeline.name}
          returnFocus={detailTrigger}
          onClose={() => showDetails('')}
        >
          <div className="dialog-body task-detail">
            <div className="entity-name">
              <Badge value={current.sync.status} />
              <span>{formatDate(current.sync.completed_at || current.sync.at)}</span>
            </div>
            {current.sync.message && <p className="wrap">{current.sync.message}</p>}
            <FullSyncProgress command={current.sync} />
          </div>
          {permitted('commands') && (
            <div className="dialog-footer">
              <button className="button secondary" onClick={() => { showDetails(''); navigate('commands', current.pipeline.id) }}>
                查看该管道的命令记录
              </button>
            </div>
          )}
        </Modal>
      )}
      {command && (
        <CommandEditor node={command.node} initialAction={command.action} initialPipeline={command.pipeline} onClose={() => setCommand(undefined)} />
      )}
    </section>
  )
}
