import { useState } from 'react'
import { FilterSelect, ResetFilters, SearchField } from './Filters'
import { accessible } from '../navigation'
import { canWrite } from '../model'
import type { CommandAction, Node } from '../model'
import { activeCommand, pipelineViews } from '../operations'
import type { PipelineView } from '../operations'
import { pipelineSelectNode } from '../selectors'
import { useConsole } from '../store'
import { formatDate } from '../format'
import { Badge } from './UI'
import type { TableColumn } from './UI'
import { PagedTable } from './Telemetry'
import { CommandEditor } from './CommandEditor'
import { FullSyncProgress } from './FullSyncProgress'
import { Direction } from './Health'

export function FullSyncPage() {
  const { snapshot, filter, navigate, user, busy } = useConsole()
  const [pipeline, setPipeline] = useState(filter)
  const [status, setStatus] = useState('')
  const [search, setSearch] = useState('')
  const [command, setCommand] = useState<{ node: Node; action: CommandAction; pipeline: string }>()
  const sources = new Map(snapshot.sources.map((source) => [source.id, source.name]))
  const term = search.trim().toLowerCase()
  const rows = [...pipelineViews(snapshot).values()]
  const group = ({ sync }: PipelineView) =>
    !sync ? 'none' : activeCommand(sync) ? 'active' : sync.status.toUpperCase() === 'FAILED' ? 'failed' : 'done'
  const filtered = rows
    .filter(
      (row) =>
        (!pipeline || row.pipeline.id === pipeline) &&
        (!status || group(row) === status) &&
        [
          row.pipeline.name,
          row.pipeline.id,
          row.channel?.name,
          sources.get(row.pipeline.source_id ?? ''),
          sources.get(row.pipeline.target_id ?? ''),
        ].some((name) => name?.toLowerCase().includes(term)),
    )
    .sort((a, b) => Number(group(b) === 'active') - Number(group(a) === 'active'))
  const columns: TableColumn<PipelineView>[] = [
    {
      title: '同步管道',
      render: (row) => (
        <div className="entity-name">
          <button className="text-link" onClick={() => navigate('pipelines', row.pipeline.id)}>
            {row.pipeline.name}
          </button>
          <span>{row.channel?.name}</span>
        </div>
      ),
    },
    { title: '同步方向', render: (row) => <Direction row={row} /> },
    {
      title: '最近执行',
      render: (row) =>
        row.sync ? (
          <div className="entity-name">
            <Badge value={row.sync.status} />
            <span>{formatDate(row.sync.at)}</span>
          </div>
        ) : (
          '未执行'
        ),
    },
    {
      title: '全量进度',
      render: (row) =>
        row.sync ? (
          <>
            <FullSyncProgress command={row.sync} />
            {row.sync.message && <p className="wrap">{row.sync.message}</p>}
          </>
        ) : (
          '—'
        ),
    },
    {
      title: '操作',
      render: (row) => {
        const node = pipelineSelectNode(snapshot, row.pipeline.id)
        const active = group(row) === 'active'
        const reason = !node
          ? '没有可用的采集节点'
          : active
            ? ''
            : row.channel?.status === 'START'
              ? '请先暂停所属通道'
              : row.pipeline.parameters.conflict_policy !== 'UPSERT'
                ? '仅 UPSERT 支持全量'
                : ''
        return (
          <div className="entity-name">
            <div className="row-actions">
              {canWrite(user, 'fullsync', snapshot.roles) && (
                <button
                  className={'text-link' + (active ? ' danger' : '')}
                  disabled={busy || !!reason}
                  onClick={() =>
                    node &&
                    setCommand({ node, action: active ? 'cancel-full-sync' : 'full-sync', pipeline: row.pipeline.id })
                  }
                >
                  {active ? '取消全量' : group(row) === 'failed' ? '重新执行' : '开始全量'}
                </button>
              )}
              {user && accessible('consistency_checks', user.role, snapshot.roles) && (
                <button className="text-link" onClick={() => navigate('consistency_checks', row.pipeline.id)}>
                  校验
                </button>
              )}
              <button className="text-link" onClick={() => navigate('commands', row.pipeline.id)}>
                记录
              </button>
            </div>
            {canWrite(user, 'fullsync', snapshot.roles) && reason && (
              <span>
                {reason}
                {row.channel?.status === 'START' && user && accessible('channels', user.role, snapshot.roles) && (
                  <button className="text-link" onClick={() => navigate('channels', row.pipeline.channel_id)}>
                    {' '}
                    前往通道
                  </button>
                )}
              </span>
            )}
          </div>
        )
      },
    },
  ]
  return (
    <section className="panel">
      <div className="table-toolbar">
        <SearchField label="搜索管道" placeholder="搜索管道、通道或数据源" value={search} onChange={setSearch} />
        <FilterSelect
          label="管道"
          value={pipeline}
          options={snapshot.pipelines.map((p) => ({ value: p.id, label: p.name }))}
          onChange={setPipeline}
        />
        <FilterSelect
          label="执行状态"
          value={status}
          options={[
            { value: 'none', label: '未执行' },
            { value: 'active', label: '进行中' },
            { value: 'failed', label: '失败' },
            { value: 'done', label: '已结束' },
          ]}
          onChange={setStatus}
        />
        <ResetFilters
          active={!!(search || pipeline || status)}
          onReset={() => {
            setSearch('')
            setPipeline('')
            setStatus('')
          }}
        />
        <span className="toolbar-space" />
        <button className="text-link" onClick={() => navigate('pipelines')}>
          管理管道
        </button>
      </div>
      <PagedTable
        columns={columns}
        rows={filtered}
        rowKey={(row) => row.pipeline.id}
        resetKey={JSON.stringify([status, pipeline, search])}
      />
      {command && (
        <CommandEditor
          node={command.node}
          initialAction={command.action}
          initialPipeline={command.pipeline}
          onClose={() => setCommand(undefined)}
        />
      )}
    </section>
  )
}
