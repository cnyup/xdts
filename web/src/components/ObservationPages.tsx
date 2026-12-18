import { useEffect, useState } from 'react'
import { tail, useLogFilter } from '../stores/logStore'
import { text } from '../i18n'
import { canWrite, keyActions } from '../model'
import type { AuditRecord, Command, LogRecord, NodeStatus, Node } from '../model'
import { referenceLabel } from '../schema'
import { pipelineSelectNode } from '../selectors'
import { useConsole } from '../store'
import { Badge, Modal } from './UI'
import { formatDate } from '../format'
import type { TableColumn } from './UI'
import { HistoryTable, ObservationToolbar, PagedTable } from './Telemetry'
import { useHistoryQuery } from '../history'
import { CommandEditor } from './CommandEditor'
import { FullSyncProgress } from './FullSyncProgress'
import { statusKey } from '../ordering'
import { useTimeRange } from '../timeRange'
import { ResetFilters, SearchField } from './Filters'
import { TimeRangeFields } from './TimeRangeFields'
import { PageTabs } from './PageTabs'
import { BatchTrace, BatchButton, TraceStage, TraceDuration, TraceCounts } from './BatchTrace'
import { accessible } from '../navigation'
import { ArrowUpRight } from 'lucide-react'

export function LogsPage() {
  const snapshot = useConsole((state) => state.snapshot)
  const initial = useConsole((state) => state.filter)
  const view = useConsole((s) => s.view)
  const tab = view === 'etl' || view === 'history' || view === 'live' ? view : initial ? 'history' : 'live'
  const live = tab === 'live'
  const tracing = tab === 'etl'
  const [stage, setStage] = useState('')
  const [batch, setBatch] = useState<LogRecord>()
  const [frozen, setFrozen] = useState<LogRecord[]>()
  const filters = useLogFilter()
  const { node, pipeline, level, search, change, reset } = filters
  const setNode = (node: string) => change({ node })
  const setPipeline = (pipeline: string) => change({ pipeline })
  const setLevel = (level: string) => change({ level })
  const setSearch = (search: string) => change({ search })
  useEffect(() => {
    change({ pipeline: initial })
    return reset
  }, [initial, change, reset])
  const timeRange = useTimeRange()
  const history = useHistoryQuery<LogRecord>(
    'logs',
    !live,
    timeRange.resolved,
    {
      node_id: node,
      pipeline_id: pipeline,
      level,
      search: search.trim(),
      etl_stage: tracing ? stage || 'all' : undefined,
    },
    timeRange.refreshVersion,
  )
  const columns: TableColumn<LogRecord>[] = [
    { title: text.at, render: (log) => <span className="mono subtle nowrap">{formatDate(log.at)}</span> },
    { title: text.level, render: (log) => <Badge value={log.level} /> },
    { title: text.node, render: (log) => referenceLabel(snapshot, 'nodes', log.node_id) },
    { title: text.pipeline, render: (log) => referenceLabel(snapshot, 'pipelines', log.pipeline_id) },
    {
      title: text.message,
      render: (log) => (
        <div className="log-message">
          <p>{log.message}</p>
          {log.fields?.component === 'etl' && (
            <div className="trace-inline">
              <TraceStage log={log} />
              <BatchButton log={log} onOpen={() => setBatch(log)} />
            </div>
          )}
          {(log.fields?.reason || log.fields?.error_reason) && (
            <p className="log-error-reason">
              <b>
                {text.errorReason}
                {text.colon}
              </b>
              {log.fields.reason || log.fields.error_reason}
            </p>
          )}
          {Object.keys(log.fields ?? {}).length > 0 && (
            <details>
              <summary>{log.fields?.error_code || text.fields}</summary>
              <div className="log-fields">
                {Object.entries(log.fields ?? {}).map(([key, value]) => (
                  <span key={key}>
                    <b>{key}</b>={value}
                  </span>
                ))}
              </div>
            </details>
          )}
        </div>
      ),
    },
  ]
  const traceColumns: TableColumn<LogRecord>[] = [
    { title: '批次 ID', render: (log) => <BatchButton log={log} onOpen={() => setBatch(log)} /> },
    { title: '阶段与结果', render: (log) => <TraceStage log={log} /> },
    { title: text.pipeline, render: (log) => referenceLabel(snapshot, 'pipelines', log.pipeline_id) },
    { title: text.node, render: (log) => referenceLabel(snapshot, 'nodes', log.node_id) },
    { title: '输入 → 输出事件', render: (log) => <TraceCounts log={log} /> },
    { title: '耗时', render: (log) => <TraceDuration log={log} /> },
    { title: '错误码', render: (log) => <span className="mono">{log.fields?.error_code ?? '—'}</span> },
    { title: text.at, render: (log) => <span className="mono subtle nowrap">{formatDate(log.at)}</span> },
  ]
  const recent = tail(frozen ?? snapshot.logs, filters)
  const codes = Array.from(
    new Set(
      [filters.code, ...(frozen ?? snapshot.logs).map((row) => row.fields?.error_code)].filter((v): v is string => !!v),
    ),
  )
  return (
    <section className="panel">
      <PageTabs
        page="logs"
        label="日志视图"
        value={tab}
        tabs={[
          ['live', '实时日志'],
          ['history', '历史查询'],
          ['etl', 'ETL 追踪'],
        ]}
        hint={live ? '管理端最近 5 条上报' : tracing ? '点击批次 ID 查看跨节点明细' : undefined}
      >
        <ObservationToolbar
          snapshot={snapshot}
          node={node}
          pipeline={pipeline}
          onNode={setNode}
          onPipeline={setPipeline}
          search={search}
          onSearch={setSearch}
          level={level}
          onLevel={setLevel}
          code={live ? filters.code : undefined}
          onCode={live ? (code) => change({ code }) : undefined}
          codes={codes}
          stage={tracing ? stage : undefined}
          onStage={tracing ? setStage : undefined}
          timeRange={live ? undefined : timeRange}
        />
        {live ? (
          <>
            <div className="log-controls">
              <button className="button secondary small" onClick={() => setFrozen(frozen ? undefined : snapshot.logs)}>
                {frozen ? '继续滚动' : '暂停滚动'}
              </button>
              <span>
                {frozen ? '已暂停' : '最近上报'} · 匹配 {recent.length} 条
              </span>
            </div>
            <PagedTable
              columns={columns}
              rows={recent}
              resetKey={JSON.stringify([node, pipeline, level, filters.code, search])}
              rowKey={(item) => item.id}
            />
          </>
        ) : (
          <HistoryTable columns={tracing ? traceColumns : columns} history={history} rowKey={(log) => log.id} />
        )}
      </PageTabs>
      {batch && <BatchTrace log={batch} onClose={() => setBatch(undefined)} />}
    </section>
  )
}

export function PositionsPage() {
  const snapshot = useConsole((state) => state.snapshot)
  const user = useConsole((state) => state.user)
  const initial = useConsole((state) => state.filter)
  const [node, setNode] = useState(''),
    [pipeline, setPipeline] = useState(initial)
  const [editing, setEditing] = useState<{
    node: Node
    pipeline: string
    action: 'reset-position' | 'delete-position'
  } | null>(null)
  const rows = snapshot.statuses.filter(
    (status) => status.stage !== 'CONFIGURATION' && (!node || status.node_id === node) && (!pipeline || status.pipeline_id === pipeline),
  )
  const columns: TableColumn<NodeStatus>[] = [
    { title: text.node, render: (status) => referenceLabel(snapshot, 'nodes', status.node_id) },
    { title: text.pipeline, render: (status) => referenceLabel(snapshot, 'pipelines', status.pipeline_id) },
    { title: text.stage, render: (status) => status.stage },
    { title: text.status, render: (status) => <Badge value={status.status} /> },
    { title: text.binlogFile, render: (status) => <span className="mono">{status.position?.file || '—'}</span> },
    { title: text.binlogOffset, render: (status) => status.position?.offset ?? '—' },
    {
      title: text.gtid,
      render: (status) =>
        status.position?.gtid ? (
          <details>
            <summary>查看 GTID</summary>
            <code className="mono wrap">{status.position.gtid}</code>
          </details>
        ) : (
          '—'
        ),
    },
    { title: '位点最近变化', render: (status) => formatDate(status.position_at ?? '') },
    { title: text.message, render: (status) => <span className="wrap">{status.message || '—'}</span> },
    { title: text.at, render: (status) => formatDate(status.at) },
  ]
  if (canWrite(user, 'positions', snapshot.roles))
    columns.push({
      title: text.actions,
      render: (status) => {
        const node = pipelineSelectNode(snapshot, status.pipeline_id)
        const pipeline = snapshot.pipelines.find((item) => item.id === status.pipeline_id)
        const channel = snapshot.channels.find((item) => item.id === pipeline?.channel_id)
        return (
          <>
            <button
              className="text-link small"
              title="手动指定恢复时的增量起点"
              disabled={!node}
              onClick={() => {
                if (node) setEditing({ node, pipeline: status.pipeline_id, action: 'reset-position' })
              }}
            >
              {text.resetPosition}
            </button>{' '}
            {channel?.status === 'STOP' && (
              <button
                className="text-link small"
                title="下次启动时从源库最新位点开始"
                disabled={!node}
                onClick={() => {
                  if (node) setEditing({ node, pipeline: status.pipeline_id, action: 'delete-position' })
                }}
              >
                {text.deletePosition}
              </button>
            )}
          </>
        )
      },
    })
  return (
    <>
      <section className="panel">
        <ObservationToolbar
          snapshot={snapshot}
          node={node}
          pipeline={pipeline}
          onNode={setNode}
          onPipeline={setPipeline}
        />
        <PagedTable columns={columns} rows={rows} rowKey={statusKey} resetKey={JSON.stringify([node, pipeline])} />
      </section>
      {editing && (
        <CommandEditor
          node={editing.node}
          initialAction={editing.action}
          initialPipeline={editing.pipeline}
          onClose={() => setEditing(null)}
        />
      )}
    </>
  )
}

export function CommandsPage() {
  const snapshot = useConsole((state) => state.snapshot)
  const navigate = useConsole((state) => state.navigate)
  const user = useConsole((s) => s.user)
  const initial = useConsole((state) => state.filter)
  const [node, setNode] = useState(''),
    [pipeline, setPipeline] = useState(initial)
  const timeRange = useTimeRange()
  const labels: Record<string, string> = {
    'test-source': text.testSource,
    'full-sync': text.fullSync,
    'cancel-full-sync': text.cancelFullSync,
    'sync-keys': text.syncKeys,
    'delete-keys': text.deleteKeys,
    'read-position': '读取源库位点',
    'key-tables': '读取管道源表',
    'key-columns': '识别键列',
    'reset-position': text.resetPosition,
    'delete-position': text.deletePosition,
    restart: text.restart,
    'list-databases': text.databases,
    'list-tables': text.tables,
    'list-columns': text.columnList,
  }
  const [metadata, setMetadata] = useState<Command | null>(null)
  const link = (resource: 'nodes' | 'pipelines', id: string) =>
    id ? (
      user && accessible(resource, user.role, snapshot.roles) ? (
        <button className="text-link" onClick={() => navigate(resource, id)}>
          {referenceLabel(snapshot, resource, id)}
          <ArrowUpRight size={13} />
        </button>
      ) : (
        referenceLabel(snapshot, resource, id)
      )
    ) : (
      '—'
    )
  const columns: TableColumn<Command>[] = [
    { title: text.at, render: (command) => formatDate(command.at) },
    { title: text.node, render: (command) => link('nodes', command.node_id) },
    { title: text.pipeline, render: (command) => link('pipelines', command.pipeline_id) },
    {
      title: text.action,
      render: (command) =>
        keyActions.includes(command.action)
          ? `${labels[command.action]} · ${command.schema}.${command.table}${command.keys?.length ? ` · ${command.keys.length}${text.keysUnit}` : ''}`
          : (labels[command.action] ?? command.action),
    },
    { title: text.status, render: (command) => <Badge value={command.status} /> },
    {
      title: text.fullSyncProgress,
      render: (command) => (command.full_sync ? <FullSyncProgress command={command} /> : '—'),
    },
    { title: text.message, render: (command) => <span className="wrap">{command.message || '—'}</span> },
    { title: text.completeAt, render: (command) => formatDate(command.completed_at) },
    {
      title: text.metadataResult,
      render: (command) =>
        command.metadata ? (
          <button className="text-link" onClick={() => setMetadata(command)}>
            {text.details}
          </button>
        ) : (
          '—'
        ),
    },
  ]
  const activeSyncs = snapshot.commands.filter(
    (command) =>
      command.action === 'full-sync' &&
      ['PENDING', 'SENT', 'RUNNING'].includes(command.status.toUpperCase()) &&
      (!node || command.node_id === node) &&
      (!pipeline || command.pipeline_id === pipeline),
  )
  const history = useHistoryQuery<Command>(
    'commands',
    timeRange.resolved.active,
    timeRange.resolved,
    { node_id: node, pipeline_id: pipeline },
    timeRange.refreshVersion,
  )
  return (
    <>
      {activeSyncs.length > 0 && (
        <section className="panel">
          <div className="panel-heading">
            <h2>进行中的全量同步</h2>
            <span className="muted">当前进度不受历史时间范围限制</span>
          </div>
          <PagedTable
            rows={activeSyncs}
            columns={columns.filter((column) =>
              [text.node, text.pipeline, text.status, text.fullSyncProgress, text.message].includes(column.title),
            )}
            rowKey={(command) => command.id}
          />
        </section>
      )}
      <section className="panel">
        <ObservationToolbar
          snapshot={snapshot}
          node={node}
          pipeline={pipeline}
          onNode={setNode}
          onPipeline={setPipeline}
          timeRange={timeRange}
        />
        <HistoryTable columns={columns} history={history} rowKey={(command) => command.id} />
      </section>
      {metadata && (
        <Modal drawer title={text.metadataResult} onClose={() => setMetadata(null)} wide>
          <div className="dialog-body">
            <pre className="mono wrap">{JSON.stringify(metadata.metadata, null, 2)}</pre>
          </div>
        </Modal>
      )}
    </>
  )
}

export function AuditPage() {
  const snapshot = useConsole((state) => state.snapshot)
  const timeRange = useTimeRange()
  const [search, setSearch] = useState('')
  const history = useHistoryQuery<AuditRecord>(
    'audit',
    timeRange.resolved.active,
    timeRange.resolved,
    { search: search.trim() },
    timeRange.refreshVersion,
  )
  const columns: TableColumn<AuditRecord>[] = [
    { title: text.at, render: (audit) => formatDate(audit.at) },
    { title: text.account, render: (audit) => referenceLabel(snapshot, 'users', audit.user_id) },
    { title: text.action, render: (audit) => audit.action },
    { title: text.resource, render: (audit) => audit.resource },
  ]
  return (
    <>
      <section className="panel">
        <div className="table-toolbar">
          <SearchField label="搜索操作或资源" value={search} onChange={setSearch} />
          <ResetFilters active={!!search} range={timeRange} onReset={() => setSearch('')} />
          <span className="toolbar-space" />
          <TimeRangeFields range={timeRange} />
        </div>
        <HistoryTable columns={columns} history={history} rowKey={(audit) => audit.id} />
      </section>
    </>
  )
}
