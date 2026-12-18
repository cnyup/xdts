import { useEffect, useState } from 'react'
import { tail, useLogFilter } from '../stores/logStore'
import { text } from '../i18n'
import { canWrite, entityList, keyActions } from '../model'
import type { AuditRecord, Command, LogRecord, NodeStatus, Node, Resource } from '../model'
import { referenceLabel } from '../schema'
import { pipelineSelectNode } from '../selectors'
import { useConsole } from '../store'
import { Badge, DataTable, Modal, TableValue } from './UI'
import { formatDate, formatNumber } from '../format'
import type { TableColumn } from './UI'
import { HistoryTable, ObservationToolbar, PagedTable } from './Telemetry'
import { useHistoryQuery } from '../history'
import { CommandEditor } from './CommandEditor'
import { FullSyncProgress, FullSyncSummary } from './FullSyncProgress'
import { compareTime, statusKey } from '../ordering'
import { useTimeRange } from '../timeRange'
import { ResetFilters, SearchField } from './Filters'
import { TimeRangeFields } from './TimeRangeFields'
import { PageTabs } from './PageTabs'
import { BatchTrace, BatchButton, TraceStage, TraceDuration, TraceCounts } from './BatchTrace'
import { accessible } from '../navigation'
import { ArrowUpRight } from 'lucide-react'
import { activeCommand } from '../operations'
import { syncStageName } from '../diagnostics'
import { DiagnosticContext } from './DiagnosticContext'

export function LogsPage() {
  const snapshot = useConsole((state) => state.snapshot)
  const pipeline = useConsole((state) => state.filter)
  const navigate = useConsole((state) => state.navigate)
  const view = useConsole((s) => s.view)
  const tab = view === 'etl' || view === 'live' ? view : 'history'
  const live = tab === 'live'
  const tracing = tab === 'etl'
  const [stage, setStage] = useState('')
  const [batch, setBatch] = useState<LogRecord>()
  const [details, setDetails] = useState<LogRecord>()
  const [frozen, setFrozen] = useState<LogRecord[]>()
  const filters = useLogFilter()
  const { node, search, change, reset } = filters
  const level = view === 'errors' ? 'ERROR' : filters.level
  const setNode = (node: string) => change({ node })
  const setPipeline = (pipeline: string) => navigate('logs', pipeline, view)
  const setLevel = (level: string) => {
    change({ level })
    if (view === 'errors') navigate('logs', useConsole.getState().filter, 'history')
  }
  const setSearch = (search: string) => change({ search })
  useEffect(() => reset, [reset])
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
    {
      title: '时间与级别',
      render: (log) => (
        <div className="diagnostic-cell">
          <Badge value={log.level} />
          <time dateTime={log.at}>{formatDate(log.at)}</time>
        </div>
      ),
    },
    {
      title: '管道与节点',
      render: (log) => (
        <div className="diagnostic-cell">
          {log.pipeline_id && (
            <button className="text-link" onClick={() => setPipeline(log.pipeline_id)}>
              {referenceLabel(snapshot, 'pipelines', log.pipeline_id)}
            </button>
          )}
          <small>{referenceLabel(snapshot, 'nodes', log.node_id)}</small>
        </div>
      ),
    },
    {
      title: text.message,
      render: (log) => (
        <div className="log-message diagnostic-cell">
          <p className="diagnostic-excerpt">{log.message}</p>
          {(log.fields?.reason || log.fields?.error_reason) && (
            <p className="diagnostic-excerpt diagnostic-error">{log.fields.reason || log.fields.error_reason}</p>
          )}
          <div className="diagnostic-actions">
            <button type="button" className="text-link small" onClick={() => setDetails(log)}>
              日志详情
            </button>
            <BatchButton log={log} onOpen={() => setBatch(log)} />
          </div>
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
  const recent = tail(frozen ?? snapshot.logs, { ...filters, pipeline, level })
  const codes = Array.from(
    new Set(
      [filters.code, ...(frozen ?? snapshot.logs).map((row) => row.fields?.error_code)].filter((v): v is string => !!v),
    ),
  )
  return (
    <>
      <DiagnosticContext pipeline={pipeline} page="logs" />
      <section className="panel">
        <PageTabs
          page="logs"
          label="日志视图"
          value={tab}
          tabs={[
            ['history', '历史日志'],
            ['live', '最新上报'],
            ['etl', '批次追踪'],
          ]}
          hint={live ? '显示最新上报，完整记录见历史日志' : undefined}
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
            onCode={live && codes.length ? (code) => change({ code }) : undefined}
            codes={codes}
            stage={tracing ? stage : undefined}
            onStage={tracing ? setStage : undefined}
            timeRange={live ? undefined : timeRange}
          >
            {!tracing && !level && (
              <button type="button" className="text-link small" onClick={() => setLevel('ERROR')}>
                只看错误
              </button>
            )}
          </ObservationToolbar>
          {live ? (
            <>
              <div className="log-controls">
                <button
                  className="button secondary small"
                  onClick={() => setFrozen(frozen ? undefined : snapshot.logs)}
                >
                  {frozen ? '继续更新' : '暂停更新'}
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
                emptyMessage="最新上报中没有匹配日志"
                emptyDescription="切换到历史日志可查看更长时间内的记录。"
              />
            </>
          ) : (
            <HistoryTable
              columns={tracing ? traceColumns : columns}
              history={history}
              rowKey={(log) => log.id}
              emptyMessage={tracing ? '所选范围内没有批次记录' : '所选范围内没有匹配日志'}
              emptyDescription="扩大时间范围或清除筛选条件。"
            />
          )}
        </PageTabs>
      </section>
      {details && (
        <Modal title="日志详情" description={formatDate(details.at)} drawer onClose={() => setDetails(undefined)}>
          <div className="dialog-body">
            <dl className="entity-details">
              <div>
                <dt>{text.level}</dt>
                <dd>
                  <Badge value={details.level} />
                </dd>
              </div>
              <div>
                <dt>{text.pipeline}</dt>
                <dd>{referenceLabel(snapshot, 'pipelines', details.pipeline_id)}</dd>
              </div>
              <div>
                <dt>{text.node}</dt>
                <dd>{referenceLabel(snapshot, 'nodes', details.node_id)}</dd>
              </div>
              <div>
                <dt>{text.message}</dt>
                <dd>{details.message}</dd>
              </div>
              {(details.fields?.reason || details.fields?.error_reason) && (
                <div>
                  <dt>{text.errorReason}</dt>
                  <dd>{details.fields.reason || details.fields.error_reason}</dd>
                </div>
              )}
            </dl>
            {details.fields?.component === 'etl' && (
              <div className="diagnostic-details-block diagnostic-actions">
                <TraceStage log={details} />
                <BatchButton
                  log={details}
                  onOpen={() => {
                    setBatch(details)
                    setDetails(undefined)
                  }}
                />
              </div>
            )}
            {Object.keys(details.fields ?? {}).length > 0 && (
              <details className="diagnostic-details-block">
                <summary>{text.fields}</summary>
                <dl className="entity-details">
                  {Object.entries(details.fields ?? {}).map(([key, value]) => (
                    <div key={key}>
                      <dt>{key}</dt>
                      <dd>{value}</dd>
                    </div>
                  ))}
                </dl>
              </details>
            )}
          </div>
        </Modal>
      )}
      {batch && <BatchTrace log={batch} onClose={() => setBatch(undefined)} />}
    </>
  )
}

export function PositionsPage() {
  const snapshot = useConsole((state) => state.snapshot)
  const user = useConsole((state) => state.user)
  const pipeline = useConsole((state) => state.filter)
  const navigate = useConsole((state) => state.navigate)
  const [node, setNode] = useState('')
  const [selected, setSelected] = useState('')
  const detail = snapshot.statuses.find((status) => statusKey(status) === selected)
  const [editing, setEditing] = useState<{
    node: Node
    pipeline: string
    action: 'reset-position' | 'delete-position'
  } | null>(null)
  const rows = snapshot.statuses
    .filter(
      (status) =>
        status.stage !== 'CONFIGURATION' &&
        (!node || status.node_id === node) &&
        (!pipeline || status.pipeline_id === pipeline),
    )
    .toSorted((left, right) => compareTime(right.position_at || right.at, left.position_at || left.at))
  const selector = detail && pipelineSelectNode(snapshot, detail.pipeline_id)
  const channelID = snapshot.pipelines.find(({ id }) => id === detail?.pipeline_id)?.channel_id
  const channel = snapshot.channels.find(({ id }) => id === channelID)
  const canEdit = canWrite(user, 'positions', snapshot.roles)
  function editPosition(action: 'reset-position' | 'delete-position') {
    if (!detail || !selector) return
    setSelected('')
    setEditing({ node: selector, pipeline: detail.pipeline_id, action })
  }
  const columns: TableColumn<NodeStatus>[] = [
    {
      title: text.pipeline,
      render: (status) => (
        <div className="diagnostic-cell">
          <button className="text-link" onClick={() => navigate('positions', status.pipeline_id)}>
            {referenceLabel(snapshot, 'pipelines', status.pipeline_id)}
          </button>
          <small>{referenceLabel(snapshot, 'nodes', status.node_id)}</small>
        </div>
      ),
    },
    {
      title: '阶段与状态',
      render: (status) => (
        <div className="diagnostic-cell">
          <span title={status.stage}>{syncStageName(status.stage)}</span>
          <Badge value={status.status} />
        </div>
      ),
    },
    {
      title: 'Binlog 位点',
      render: (status) =>
        status.position?.file ? (
          <span className="mono wrap">
            {status.position.file}:{status.position.offset ?? 0}
          </span>
        ) : (
          status.position?.offset || '—'
        ),
    },
    {
      title: text.gtid,
      render: (status) =>
        status.position?.gtid ? (
          <TableValue
            title={text.gtid}
            description={`${referenceLabel(snapshot, 'pipelines', status.pipeline_id)} · ${syncStageName(status.stage)}`}
            value={status.position.gtid}
          />
        ) : (
          '—'
        ),
    },
    { title: '位点最近变化', render: (status) => formatDate(status.position_at ?? '') },
    {
      title: text.details,
      render: (status) => (
        <button className="text-link small" onClick={() => setSelected(statusKey(status))}>
          位点详情
        </button>
      ),
    },
  ]
  return (
    <>
      <DiagnosticContext pipeline={pipeline} page="positions" />
      <section className="panel">
        <ObservationToolbar
          snapshot={snapshot}
          node={node}
          pipeline={pipeline}
          onNode={setNode}
          onPipeline={(value) => navigate('positions', value)}
        />
        <PagedTable
          columns={columns}
          rows={rows}
          rowKey={statusKey}
          resetKey={JSON.stringify([node, pipeline])}
          emptyMessage="暂无同步位点上报"
          emptyDescription={
            node || pipeline ? '清除筛选可以查看其他管道，或等所选管道的节点上报位点。' : '管道开始同步后会显示位点。'
          }
        />
      </section>
      {detail && (
        <Modal
          title="位点详情"
          description={referenceLabel(snapshot, 'pipelines', detail.pipeline_id)}
          drawer
          onClose={() => setSelected('')}
        >
          <div className="dialog-body">
            <dl className="entity-details">
              <div>
                <dt>{text.node}</dt>
                <dd>{referenceLabel(snapshot, 'nodes', detail.node_id)}</dd>
              </div>
              <div>
                <dt>{text.stage}</dt>
                <dd>
                  {syncStageName(detail.stage)} · {detail.stage}
                </dd>
              </div>
              <div>
                <dt>{text.status}</dt>
                <dd>
                  <Badge value={detail.status} />
                </dd>
              </div>
              <div>
                <dt>{text.binlogFile}</dt>
                <dd className="mono">{detail.position?.file || '—'}</dd>
              </div>
              <div>
                <dt>{text.binlogOffset}</dt>
                <dd>{detail.position?.offset ?? '—'}</dd>
              </div>
              <div>
                <dt>位点最近变化</dt>
                <dd>{formatDate(detail.position_at ?? '')}</dd>
              </div>
              <div>
                <dt>{text.at}</dt>
                <dd>{formatDate(detail.at)}</dd>
              </div>
              {detail.message && (
                <div>
                  <dt>{text.message}</dt>
                  <dd>{detail.message}</dd>
                </div>
              )}
            </dl>
          </div>
          {canEdit && selector && (
            <div className="dialog-footer">
              <button type="button" className="button secondary" onClick={() => editPosition('reset-position')}>
                {text.resetPosition}
              </button>
              {channel?.status === 'STOP' && (
                <button type="button" className="button secondary" onClick={() => editPosition('delete-position')}>
                  {text.deletePosition}
                </button>
              )}
            </div>
          )}
        </Modal>
      )}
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

const commandLabels: Record<string, string> = {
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

export function CommandsPage() {
  const { snapshot, navigate, user, filter: pipeline } = useConsole()
  const [node, setNode] = useState('')
  const [status, setStatus] = useState('')
  const [opened, setOpened] = useState<Command>()
  const timeRange = useTimeRange()
  const detail = opened && (snapshot.commands.find((command) => command.id === opened.id) ?? opened)
  const link = (resource: 'nodes' | 'pipelines', id: string) =>
    user && id && accessible(resource, user.role, snapshot.roles) ? (
      <button className="text-link" onClick={() => navigate(resource, id)}>
        {referenceLabel(snapshot, resource, id)}
        <ArrowUpRight size={13} aria-hidden="true" />
      </button>
    ) : (
      referenceLabel(snapshot, resource, id)
    )
  const columns: TableColumn<Command>[] = [
    {
      title: '操作与时间',
      render: (command) => (
        <div className="diagnostic-cell">
          <button type="button" className="text-link" onClick={() => setOpened(command)}>
            {commandLabels[command.action] ?? command.action}
          </button>
          <small>{formatDate(command.at)}</small>
        </div>
      ),
    },
    {
      title: '管道与节点',
      render: (command) => (
        <div className="diagnostic-cell">
          {command.pipeline_id && link('pipelines', command.pipeline_id)}
          <small>{link('nodes', command.node_id)}</small>
        </div>
      ),
    },
    {
      title: text.status,
      render: (command) => (
        <div className="diagnostic-cell">
          <Badge value={command.status} />
          {(command.full_sync || command.message) && (
            <span className="diagnostic-excerpt">
              {command.full_sync && activeCommand(command) ? <FullSyncSummary command={command} /> : command.message}
            </span>
          )}
        </div>
      ),
    },
    { title: text.completeAt, render: (command) => formatDate(command.completed_at) },
  ]
  const activeSyncs = snapshot.commands.filter(
    (command) =>
      command.action === 'full-sync' &&
      activeCommand(command) &&
      (!status || command.status === status) &&
      (!node || command.node_id === node) &&
      (!pipeline || command.pipeline_id === pipeline),
  )
  const history = useHistoryQuery<Command>(
    'commands',
    timeRange.resolved.active,
    timeRange.resolved,
    { node_id: node, pipeline_id: pipeline, status },
    timeRange.refreshVersion,
  )
  const metadata = detail?.metadata
  return (
    <>
      <DiagnosticContext pipeline={pipeline} page="commands" />
      <section className="panel">
        <ObservationToolbar
          snapshot={snapshot}
          node={node}
          pipeline={pipeline}
          onNode={setNode}
          onPipeline={(value) => navigate('commands', value)}
          status={status}
          onStatus={setStatus}
          timeRange={timeRange}
        />
        <HistoryTable
          columns={columns}
          history={history}
          rowKey={(command) => command.id}
          emptyMessage="没有匹配的命令记录"
          emptyDescription="扩大时间范围或选择其他状态。"
        />
      </section>
      {activeSyncs.length > 0 && (
        <details className="panel diagnostic-fold">
          <summary>进行中的全量同步 · {formatNumber(activeSyncs.length)} 条（不限时间）</summary>
          <PagedTable rows={activeSyncs} columns={columns} rowKey={(command) => command.id} />
        </details>
      )}
      {detail && (
        <Modal
          drawer
          title={commandLabels[detail.action] ?? detail.action}
          description="命令执行详情"
          onClose={() => setOpened(undefined)}
          wide
        >
          <div className="dialog-body">
            <dl className="entity-details">
              <div>
                <dt>{text.status}</dt>
                <dd>
                  <Badge value={detail.status} />
                </dd>
              </div>
              <div>
                <dt>提交时间</dt>
                <dd>{formatDate(detail.at)}</dd>
              </div>
              <div>
                <dt>{text.completeAt}</dt>
                <dd>{formatDate(detail.completed_at)}</dd>
              </div>
              <div>
                <dt>{text.pipeline}</dt>
                <dd>{link('pipelines', detail.pipeline_id)}</dd>
              </div>
              <div>
                <dt>{text.node}</dt>
                <dd>{link('nodes', detail.node_id)}</dd>
              </div>
              {detail.message && (
                <div>
                  <dt>节点应答</dt>
                  <dd>{detail.message}</dd>
                </div>
              )}
              {keyActions.includes(detail.action) && (
                <div>
                  <dt>库表与主键</dt>
                  <dd>
                    {detail.schema}.{detail.table} · {formatNumber(detail.keys?.length ?? 0)} 个主键
                  </dd>
                </div>
              )}
              {!detail.full_sync && detail.position?.gtid && (
                <div>
                  <dt>{text.gtid}</dt>
                  <dd className="mono">{detail.position.gtid}</dd>
                </div>
              )}
              {!detail.full_sync && detail.position?.file && (
                <div>
                  <dt>Binlog 位点</dt>
                  <dd className="mono">
                    {detail.position.file}:{detail.position.offset}
                  </dd>
                </div>
              )}
            </dl>
            {detail.full_sync && (
              <div className="diagnostic-details-block">
                <FullSyncProgress command={detail} />
              </div>
            )}
            {metadata && (
              <section className="diagnostic-details-block" aria-label={text.metadataResult}>
                {metadata.schemas && (
                  <ul className="diagnostic-result-list">
                    {metadata.schemas.map((schema) => (
                      <li key={schema}>{schema}</li>
                    ))}
                  </ul>
                )}
                {metadata.tables && (
                  <ul className="diagnostic-result-list">
                    {metadata.tables.map((table) => (
                      <li key={JSON.stringify([table.schema, table.name])}>
                        {table.schema}.{table.name}
                      </li>
                    ))}
                  </ul>
                )}
                {metadata.columns && (
                  <DataTable
                    columns={[
                      { title: '列名', render: (column) => column.name },
                      { title: text.type, render: (column) => column.data_kind },
                      { title: text.nullable, render: (column) => (column.nullable ? text.yes : text.no) },
                      { title: text.primaryKey, render: (column) => (column.primary_key ? text.yes : text.no) },
                    ]}
                    rows={metadata.columns}
                    rowKey={(column) => column.name}
                  />
                )}
                <details className="diagnostic-details-block">
                  <summary>原始响应</summary>
                  <pre className="table-value mono wrap">{JSON.stringify(metadata, null, 2)}</pre>
                </details>
              </section>
            )}
          </div>
        </Modal>
      )}
    </>
  )
}

const auditActions: Record<string, string> = {
  POST: '新建',
  PUT: '更新',
  DELETE: '删除',
  CHANGE_ROLE: '调整账号角色',
  FORCE_DELETE: '强制删除',
  RESET_NODE_CREDENTIALS: '重置节点凭据',
}
const auditResources: Partial<Record<string, Resource>> = {
  nodes: 'nodes',
  sources: 'sources',
  channels: 'channels',
  pipelines: 'pipelines',
  mappings: 'mappings',
  scripts: 'scripts',
  users: 'users',
  'consistency-checks': 'consistency_checks',
  'alarm-rules': 'alarm_rules',
  'notification-receivers': 'notification_receivers',
}

export function AuditPage() {
  const { snapshot, navigate, user } = useConsole()
  const timeRange = useTimeRange()
  const [search, setSearch] = useState('')
  const [opened, setOpened] = useState<AuditRecord>()
  const history = useHistoryQuery<AuditRecord>(
    'audit',
    timeRange.resolved.active,
    timeRange.resolved,
    { search: search.trim() },
    timeRange.refreshVersion,
  )
  function actionLabel(audit: AuditRecord) {
    if (audit.resource.startsWith('channels/state/')) return '变更通道状态'
    const command = commandLabels[audit.action.toLowerCase().replaceAll('_', '-')]
    return auditActions[audit.action] ?? command ?? audit.action
  }
  function resourceLabel(audit: AuditRecord) {
    const [kind = '', ...path] = audit.resource.split('/')
    const id = path.at(-1) ?? ''
    const resource = auditResources[kind]
    const entity = resource && entityList(snapshot, resource).find((item) => item.id === id)
    const label = resource ? text[resource] : kind === 'roles' ? text.roles : kind === 'commands' ? text.commands : kind
    if (resource && entity && user && accessible(resource, user.role, snapshot.roles)) {
      return (
        <button type="button" className="text-link" onClick={() => navigate(resource, id)}>
          {label} · {referenceLabel(snapshot, resource, id)}
        </button>
      )
    }
    return <span className="wrap">{[label, id].filter(Boolean).join(' · ') || '—'}</span>
  }
  const columns: TableColumn<AuditRecord>[] = [
    { title: '操作时间', render: (audit) => formatDate(audit.at) },
    { title: text.account, render: (audit) => referenceLabel(snapshot, 'users', audit.user_id) },
    {
      title: text.action,
      render: (audit) => (
        <button type="button" className="text-link" onClick={() => setOpened(audit)}>
          {actionLabel(audit)}
        </button>
      ),
    },
    { title: text.resource, render: resourceLabel },
  ]
  return (
    <>
      <section className="panel">
        <div className="table-toolbar">
          <SearchField label="搜索审计记录" placeholder="搜索资源 ID 或原始动作" value={search} onChange={setSearch} />
          <ResetFilters active={!!search} range={timeRange} onReset={() => setSearch('')} />
          <span className="toolbar-space" />
          <TimeRangeFields range={timeRange} />
        </div>
        <HistoryTable
          columns={columns}
          history={history}
          rowKey={(audit) => audit.id}
          emptyMessage="所选范围内没有审计记录"
          emptyDescription="选择更长时间范围或清除搜索条件。"
        />
      </section>
      {opened && (
        <Modal title={actionLabel(opened)} description={formatDate(opened.at)} onClose={() => setOpened(undefined)}>
          <div className="dialog-body">
            <dl className="entity-details">
              <div>
                <dt>{text.account}</dt>
                <dd>{referenceLabel(snapshot, 'users', opened.user_id)}</dd>
              </div>
              <div>
                <dt>{text.resource}</dt>
                <dd>{resourceLabel(opened)}</dd>
              </div>
              <div>
                <dt>原始动作</dt>
                <dd>
                  <code className="mono wrap">{opened.action}</code>
                </dd>
              </div>
              <div>
                <dt>资源标识</dt>
                <dd>
                  <code className="mono wrap">{opened.resource}</code>
                </dd>
              </div>
            </dl>
          </div>
        </Modal>
      )}
    </>
  )
}
