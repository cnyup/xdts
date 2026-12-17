import { PageTabs } from './PageTabs'
import { useState } from 'react'
import { ArrowUpRight, Download, KeyRound, Pause, Pencil, Play, Plus, Square, Terminal, Trash2, X } from 'lucide-react'
import { accessible } from '../navigation'
import { ActionMenu, MenuAction } from './ActionMenu'
import { PageHeading } from './PageHeading'
import { Direction, PipelineInspector, PipelineState } from './Health'
import { activeCommand, pipelineViews, needsAttention } from '../operations'
import { FilterSelect, SearchField, ResetFilters } from './Filters'
import { canWrite, commandFeature, entityList } from '../model'
import type { ChannelState, CommandAction, DataSource, Entity, Node, Resource } from '../model'
import { text, pageTitle } from '../i18n'
import { defaultEntity, definitions, displayValue, fieldLabel, pathValue, referenceLabel } from '../schema'
import { useConsole } from '../store'
import { Badge, DataTable, Modal, Pagination } from './UI'
import { formatDate } from '../format'
import type { TableColumn } from './UI'
import { CheckStatus, ConsistencyResults } from './ConsistencyResults'
import { EntityEditor } from './EntityEditor'
import { MetadataBrowser } from './MetadataBrowser'
import { CommandEditor } from './CommandEditor'
import { pipelineSelectNode, sourceOwnerNode } from '../selectors'
import { ruleState } from '../alarm'
import { LuaScriptHelp } from './LuaScriptHelp'
import { LazyLuaEditor } from './LazyLuaEditor'
import { MappingDetails } from './MappingDetails'

const stateLabel = (status: ChannelState) =>
  status === 'START' ? text.start : status === 'PAUSE' ? text.pause : text.stop

export function ResourcePage({ resource }: { resource: Resource }) {
  const snapshot = useConsole((state) => state.snapshot)
  const user = useConsole((state) => state.user)
  const initialFilter = useConsole((state) => state.filter)
  const navigate = useConsole((state) => state.navigate)
  const busy = useConsole((state) => state.busy)
  const runCheck = useConsole((state) => state.runCheck)
  const remove = useConsole((state) => state.remove)
  const forceRemoveNode = useConsole((state) => state.forceRemoveNode)
  const changeState = useConsole((state) => state.channelState)
  const downloadNode = useConsole((state) => state.downloadNode)
  const resetNodeCredentials = useConsole((state) => state.resetNodeCredentials)
  const [search, setSearch] = useState('')
  const [relation, setRelation] = useState(initialFilter)
  const [status, setStatus] = useState('')
  const [page, setPage] = useState(0)
  const [pageSize, setPageSize] = useState(10)
  const [editing, setEditing] = useState<{ entity: Entity; creating: boolean } | null>(null)
  const [deleting, setDeleting] = useState<Entity | null>(null)
  const [resetting, setResetting] = useState<Node | null>(null)
  const [opened, setViewing] = useState<Entity | null>(null)
  const viewing = opened && entityList(snapshot, resource).find((item) => item.id === opened.id)
  const [stateChange, setStateChange] = useState<{ id: string; status: ChannelState } | null>(null)
  const [commandContext, setCommandContext] = useState<{
    node: Node
    action: CommandAction
    pipeline?: string
    source?: string
  } | null>(null)
  const [metadataSource, setMetadataSource] = useState<DataSource | null>(null)
  const write = canWrite(user, resource, snapshot.roles)
  const readable = (page: Resource | 'metrics' | 'logs' | 'positions' | 'commands') =>
    !!user && accessible(page, user.role, snapshot.roles)
  const view = useConsole((s) => s.view)
  const [actionError, setActionError] = useState('')
  const [role, setRole] = useState('')
  const tabs: [string, string][] =
    resource === 'scripts'
      ? [
          ['scripts', '脚本管理'],
          ['guide', '使用说明'],
        ]
      : resource === 'consistency_checks'
        ? [
            ['config', '检查配置'],
            ['results', '差异与结果'],
          ]
        : []
  const secondary = !!tabs.length && view === tabs[1]?.[0]
  const viewingMapping = resource === 'mappings' && viewing && 'source_table' in viewing ? viewing : undefined
  const list = entityList(snapshot, resource)
  const copyingChannels = new Set<string>()
  const pipelineCounts = new Map<string, number>()
  if (resource === 'channels') {
    const active = new Set(
      snapshot.commands.filter((c) => c.action === 'full-sync' && activeCommand(c)).map((c) => c.pipeline_id),
    )
    for (const pipeline of snapshot.pipelines) {
      const id = pipeline.channel_id
      if (active.has(pipeline.id)) copyingChannels.add(id)
      pipelineCounts.set(id, (pipelineCounts.get(id) ?? 0) + 1)
    }
  }
  const views = resource === 'pipelines' ? pipelineViews(snapshot) : undefined
  const relationField =
    resource === 'consistency_checks' || resource === 'alarm_rules'
      ? 'pipeline_id'
      : resource === 'pipelines'
        ? 'channel_id'
        : resource === 'sources'
          ? 'node_id'
          : ''
  const relationList =
    resource === 'pipelines' ? snapshot.channels : resource === 'sources' ? snapshot.nodes : snapshot.pipelines
  const relationName = resource === 'pipelines' ? text.channel : resource === 'sources' ? text.node : text.pipeline
  const focused = Boolean(relation && (!relationField || !relationList.some((item) => item.id === relation)))
  const term = search.trim().toLocaleLowerCase()
  const statusKeys =
    resource === 'pipelines'
      ? ['ATTENTION', 'RUNNING', 'FULL_SYNC', 'PAUSE', 'STOP', 'ERROR', 'OFFLINE', 'WAITING']
      : resource === 'channels'
        ? ['START', 'FULL_SYNC', 'PAUSE', 'STOP']
        : resource === 'nodes'
          ? ['ONLINE', 'OFFLINE', 'DISABLED', 'WAITING']
          : resource === 'alarm_rules'
            ? ['ALARMING', 'RECOVERED', 'NORECORD']
            : resource === 'users' || resource === 'consistency_checks'
              ? ['ENABLED', 'DISABLED']
              : []
  function stateOf(entity: Entity) {
    if (resource === 'channels' && copyingChannels.has(entity.id)) return 'FULL_SYNC'
    if (resource === 'nodes' && !pathValue(entity, 'enabled')) return 'DISABLED'
    if (resource === 'alarm_rules') return ruleState(snapshot, entity.id)
    if (resource === 'users' || resource === 'consistency_checks')
      return pathValue(entity, 'enabled') ? 'ENABLED' : 'DISABLED'
    return views?.get(entity.id)?.state || String(pathValue(entity, 'status') || 'WAITING').toUpperCase()
  }
  const filtered = list.filter((entity) => {
    const row = views?.get(entity.id)
    if (role && pathValue(entity, 'role') !== role) return false
    if (relation && (focused ? entity.id !== relation : pathValue(entity, relationField) !== relation)) return false
    if (status && (status === 'ATTENTION' ? !row || !needsAttention(row) : stateOf(entity) !== status)) return false
    if (!term) return true
    // 只检索页面可见值，避免隐藏凭据、JSON 字段名或配置默认值造成误匹配。
    const state = statusKeys.length ? stateOf(entity) : ''
    const values = [entity.id, pathValue(entity, 'description'), state, text.states[state]]
    if (row)
      values.push(
        row.pipeline.parameters.conflict_policy,
        row.pipeline.parameters.sync_ddl ? 'DML + DDL' : 'DML',
        row.pipeline.parameters.dry_run ? '试运行' : '',
      )
    if (resource === 'sources' && 'host' in entity)
      values.push(entity.host + ':' + entity.port, entity.database, entity.charset)
    if (resource === 'nodes' && 'advertise' in entity)
      values.push(entity.advertise, entity.listen, entity.system?.os, entity.system?.architecture)
    if (resource === 'scripts' && 'script' in entity) values.push(entity.script)
    if (resource === 'mappings' && 'script_id' in entity && entity.script_id)
      values.push(referenceLabel(snapshot, 'scripts', entity.script_id))
    if (values.some((value) => typeof value === 'string' && value.toLocaleLowerCase().includes(term))) return true
    return definitions[resource].columns.some(
      (path) => path !== 'status' && displayValue(snapshot, resource, entity, path).toLocaleLowerCase().includes(term),
    )
  })
  function create() {
    let entity = defaultEntity(resource)
    if (relation && relationField && !focused) entity = { ...entity, [relationField]: relation }
    setEditing({ entity, creating: true })
  }
  const maxPage = Math.max(0, Math.ceil(filtered.length / pageSize) - 1)
  const currentPage = Math.min(page, maxPage)
  const paths =
    resource === 'pipelines' ? ['name', 'route', 'status', 'mapping_ids', 'policy'] : definitions[resource].columns
  const columns: TableColumn<Entity>[] = paths.map((path, index) => ({
    title: path === 'route' ? '源库 → 目标库' : path === 'policy' ? '同步策略' : fieldLabel(resource, path),
    render: (entity) => {
      const value = displayValue(snapshot, resource, entity, path)
      const view = views?.get(entity.id)
      if (view) {
        if (path === 'status') return <PipelineState row={view} />
        if (path === 'route') return <Direction row={view} />
        if (path === 'policy')
          return (
            <div className="entity-name">
              <strong>{view.pipeline.parameters.sync_ddl ? 'DML + DDL' : 'DML'}</strong>
              <span>
                {view.pipeline.parameters.conflict_policy}
                {view.pipeline.parameters.dry_run && ' · 试运行'}
              </span>
            </div>
          )
      }
      if (path === 'status') return <Badge value={stateOf(entity)} />
      if (path === 'enabled') return <Badge value={pathValue(entity, 'enabled') ? 'ENABLED' : 'DISABLED'} />
      if (resource === 'sources' && path === 'host' && 'port' in entity)
        return (
          <div className="entity-name">
            <strong className="mono">
              {value}:{entity.port}
            </strong>
            <span>
              {entity.charset}
              {entity.tls && ' · TLS'}
            </span>
          </div>
        )
      if (path === 'check_status')
        return <CheckStatus state={snapshot.consistency_states.find((item) => item.id === entity.id)} />
      if (path === 'alarm_state') return <Badge value={ruleState(snapshot, entity.id)} />
      if (path === 'last_seen')
        return <span className="mono subtle">{formatDate(String(pathValue(entity, path)))}</span>
      if (index === 0)
        return (
          <div className="entity-name">
            <button className="text-link" onClick={() => setViewing(entity)}>
              {value}
            </button>
            {view && readable('channels') ? (
              <button className="entity-ref" onClick={() => navigate('channels', view.pipeline.channel_id)}>
                {view.channel?.name || '未绑定通道'}
                <ArrowUpRight size={12} />
              </button>
            ) : (
              <span className="mono" title={entity.id}>
                {entity.id}
              </span>
            )}
          </div>
        )
      if (path === 'mapping_ids' && 'mapping_ids' in entity && readable('mappings'))
        return (
          <div className="mapping-reference-links">
            {entity.mapping_ids?.slice(0, 2).map((id) => (
              <button className="text-link" key={id} onClick={() => navigate('mappings', id)}>
                {referenceLabel(snapshot, 'mappings', id)}
              </button>
            ))}
            {entity.mapping_ids?.length > 2 && (
              <button className="text-link" onClick={() => setViewing(entity)}>
                另 {entity.mapping_ids.length - 2} 条
              </button>
            )}
          </div>
        )
      if (path === 'pipeline_id' && 'pipeline_id' in entity && readable('pipelines'))
        return (
          <button className="text-link" onClick={() => navigate('pipelines', entity.pipeline_id)}>
            {value}
          </button>
        )
      if (resource === 'sources' && path === 'node_id' && pathValue(entity, path) && readable('nodes'))
        return (
          <button className="text-link" onClick={() => navigate('nodes', String(pathValue(entity, path)))}>
            {value}
          </button>
        )
      return <span className={path.includes('nodes') ? 'node-tags' : ''}>{value}</span>
    },
  }))
  if (resource === 'nodes')
    columns.splice(2, 0, {
      title: text.systemInfo,
      render: (entity) => {
        const info = (entity as Node).system
        return info ? (
          <div className="entity-name">
            <strong>
              {info.os} / {info.architecture}
            </strong>
            <span>
              {text.cpus} {info.cpus} · {text.workers} {info.workers}
            </span>
          </div>
        ) : (
          '—'
        )
      },
    })
  if (resource === 'channels' && readable('pipelines'))
    columns.splice(2, 0, {
      title: '关联管道',
      render: (entity) => (
        <button className="text-link" onClick={() => navigate('pipelines', entity.id)}>
          {pipelineCounts.get(entity.id) ?? 0} 条管道
          <ArrowUpRight size={13} />
        </button>
      ),
    })
  columns.push({
    title: text.actions,
    render: (entity) => {
      const selector = views && pipelineSelectNode(snapshot, entity.id)
      const view = views?.get(entity.id)
      const owner = resource === 'sources' ? sourceOwnerNode(snapshot, entity as DataSource) : undefined
      const title = referenceLabel(snapshot, resource, entity.id)
      const running = stateOf(entity) === 'START'
      const status = running ? 'PAUSE' : 'START'
      const commands = [
        ['full-sync', text.fullSync],
        ['cancel-full-sync', text.cancelFullSync],
        ['sync-keys', text.syncKeys],
        ['delete-keys', text.deleteKeys],
        ['reset-position', text.resetPosition],
        ['delete-position', text.deletePosition],
      ] as const
      const permittedCommands = commands.filter(([action]) => canWrite(user, commandFeature(action), snapshot.roles))
      const more =
        write ||
        (view &&
          (readable('logs') ||
            readable('metrics') ||
            readable('consistency_checks') ||
            readable('commands') ||
            permittedCommands.length > 0)) ||
        (resource === 'nodes' && (readable('sources') || canWrite(user, 'commands', snapshot.roles)))
      return (
        <div className="row-actions">
          {resource === 'channels' && write && (
            <button
              className="text-link"
              disabled={busy || stateOf(entity) === 'FULL_SYNC'}
              onClick={() => {
                setActionError('')
                setStateChange({ id: entity.id, status })
              }}
            >
              {running ? <Pause size={13} /> : <Play size={13} />}
              {running ? text.pause : stateOf(entity) === 'PAUSE' ? '恢复' : text.start}
            </button>
          )}
          {resource === 'nodes' && write && (
            <button
              className="text-link"
              title={text.downloadNodePackageHint}
              disabled={busy}
              onClick={() => void downloadNode(entity.id)}
            >
              <Download size={14} />
              {text.downloadNodePackage}
            </button>
          )}
          {resource === 'consistency_checks' && write && (
            <button
              className="text-link"
              disabled={busy || snapshot.consistency_states.some((item) => item.id === entity.id && item.cycle)}
              onClick={() => void runCheck(entity.id)}
            >
              {text.runCheck}
            </button>
          )}
          {view && (
            <>
              {readable('logs') && (
                <button className="text-link" onClick={() => navigate('logs', entity.id)}>
                  日志
                </button>
              )}
              {readable('positions') && (
                <button className="text-link" onClick={() => navigate('positions', entity.id)}>
                  位点
                </button>
              )}
            </>
          )}
          {resource === 'sources' && write && (
            <button
              className="text-link"
              title={!owner ? text.ownershipMissing : text.sourceExecutionNode}
              disabled={busy || !owner}
              onClick={() => {
                if (owner) setCommandContext({ node: owner, action: 'test-source', source: entity.id })
              }}
            >
              {text.testSource}
            </button>
          )}
          <button className="text-link" onClick={() => setViewing(entity)}>
            {text.details}
          </button>
          {more && (
            <ActionMenu label={title}>
              {write && (
                <MenuAction disabled={busy} onClick={() => setEditing({ entity, creating: false })}>
                  <Pencil size={14} />
                  {text.edit}
                </MenuAction>
              )}
              {resource === 'nodes' && (
                <>
                  {readable('sources') && (
                    <MenuAction onClick={() => navigate('sources', entity.id)}>关联数据源</MenuAction>
                  )}
                  {canWrite(user, 'commands', snapshot.roles) && (
                    <MenuAction
                      disabled={busy || !pathValue(entity, 'enabled')}
                      onClick={() => setCommandContext({ node: entity as Node, action: 'restart' })}
                    >
                      <Terminal size={14} />
                      {text.execute}
                    </MenuAction>
                  )}
                  {write && (
                    <MenuAction
                      danger
                      disabled={busy}
                      onClick={() => {
                        setActionError('')
                        setResetting(entity as Node)
                      }}
                    >
                      <KeyRound size={14} />
                      {text.resetNodeCredentials}
                    </MenuAction>
                  )}
                </>
              )}
              {resource === 'channels' && write && (
                <MenuAction
                  danger
                  disabled={busy || pathValue(entity, 'status') === 'STOP'}
                  onClick={() => {
                    setActionError('')
                    setStateChange({ id: entity.id, status: 'STOP' })
                  }}
                >
                  <Square size={13} />
                  {text.stop}
                </MenuAction>
              )}
              {resource === 'sources' && write && (
                <MenuAction disabled={busy || !owner} onClick={() => setMetadataSource(entity as DataSource)}>
                  {text.metadata}
                </MenuAction>
              )}
              {view && (
                <>
                  {readable('logs') && (
                    <MenuAction onClick={() => navigate('logs', entity.id, 'etl')}>ETL 追踪</MenuAction>
                  )}
                  {readable('metrics') && (
                    <MenuAction onClick={() => navigate('metrics', entity.id)}>指标分析</MenuAction>
                  )}
                  {readable('consistency_checks') && (
                    <MenuAction onClick={() => navigate('consistency_checks', entity.id)}>
                      {text.consistency_checks}
                    </MenuAction>
                  )}
                  {readable('commands') && (
                    <MenuAction onClick={() => navigate('commands', entity.id)}>执行记录</MenuAction>
                  )}
                  {permittedCommands.map(([action, label]) => {
                    if (
                      (action === 'cancel-full-sync' && view.state !== 'FULL_SYNC') ||
                      (action === 'full-sync' && view.state === 'FULL_SYNC')
                    )
                      return null
                    const blocked = action === 'delete-position' && view.channel?.status !== 'STOP'
                    return (
                      <MenuAction
                        key={action}
                        disabled={busy || !selector || blocked}
                        title={
                          blocked
                            ? text.deletePositionStop
                            : action === 'reset-position'
                              ? '手动指定恢复时的增量起点'
                              : action === 'delete-position'
                                ? '下次启动时从源库最新位点开始'
                                : undefined
                        }
                        danger={
                          action.startsWith('delete') || action.startsWith('reset') || action.startsWith('cancel')
                        }
                        onClick={() => {
                          if (selector) setCommandContext({ node: selector, action, pipeline: entity.id })
                        }}
                      >
                        {label}
                      </MenuAction>
                    )
                  })}
                </>
              )}
              {write && (
                <MenuAction
                  danger
                  disabled={busy}
                  onClick={() => {
                    setActionError('')
                    setDeleting(entity)
                  }}
                >
                  <Trash2 size={14} />
                  {text.remove}
                </MenuAction>
              )}
            </ActionMenu>
          )}
        </div>
      )
    },
  })

  const listContent = (
    <>
      {!(resource === 'scripts' && secondary) && (
        <section className="panel resource-panel">
          <div className="table-toolbar">
            <SearchField
              label={text.search}
              value={search}
              onChange={(value) => {
                setSearch(value)
                setPage(0)
              }}
            />
            {focused && (
              <button
                className="button secondary small"
                onClick={() => {
                  setRelation('')
                  setPage(0)
                }}
              >
                {referenceLabel(snapshot, resource, relation)} <X size={13} aria-label={text.clearFilter} />
              </button>
            )}
            {relationField && !focused && (
              <FilterSelect
                label={relationName}
                value={relation}
                onChange={(value) => {
                  setRelation(value)
                  setPage(0)
                }}
                options={relationList.map((item) => ({ value: item.id, label: item.name }))}
              />
            )}
            {resource === 'users' && (
              <FilterSelect
                label={text.role}
                value={role}
                onChange={(value) => {
                  setRole(value)
                  setPage(0)
                }}
                options={[
                  ...['ADMIN', 'OPERATOR', 'VIEWER'].map((value) => ({ value, label: text.options[value]! })),
                  ...snapshot.roles.map((r) => ({ value: r.id, label: r.name })),
                ]}
              />
            )}
            {statusKeys.length > 0 && (
              <FilterSelect
                label={text.status}
                value={status}
                options={statusKeys.map((value) => ({
                  value,
                  label: value === 'ATTENTION' ? '需关注' : (text.states[value] ?? value),
                }))}
                onChange={(value) => {
                  setStatus(value)
                  setPage(0)
                }}
              />
            )}
            <ResetFilters
              active={!!(search || status || role || relation)}
              onReset={() => {
                setSearch('')
                setStatus('')
                setRole('')
                setRelation('')
                setPage(0)
                if (initialFilter) navigate(resource, '', view)
              }}
            />
          </div>
          {!secondary && (
            <>
              <DataTable
                columns={columns}
                rows={filtered.slice(currentPage * pageSize, (currentPage + 1) * pageSize)}
                rowKey={(entity) => entity.id}
                empty={search || relation || status || role ? text.noMatches : '暂无' + pageTitle(resource)}
              />
              <Pagination
                total={filtered.length}
                page={currentPage}
                pageSize={pageSize}
                onPage={setPage}
                onPageSize={(size) => {
                  setPageSize(size)
                  setPage(0)
                }}
              />
            </>
          )}
        </section>
      )}
      {resource === 'consistency_checks' && secondary && (
        <ConsistencyResults
          ids={new Set(filtered.map((item) => item.id))}
          resetKey={JSON.stringify([relation, term, status])}
        />
      )}
      {resource === 'scripts' && secondary && (
        <LuaScriptHelp
          onUse={
            write && !busy
              ? (example) =>
                  setEditing({
                    creating: true,
                    entity: {
                      id: '',
                      name: example.title,
                      description: example.description,
                      script: example.code,
                      timeout_ms: 100,
                    },
                  })
              : undefined
          }
        />
      )}
    </>
  )
  return (
    <>
      <PageHeading page={resource}>
        {resource === 'pipelines' && (
          <button className="button secondary" onClick={() => navigate('topology')}>
            同步拓扑
          </button>
        )}
        {write && (
          <button className="button primary" onClick={create}>
            <Plus size={16} />
            {text.add}
            {resource === 'nodes' ? text.node : resource === 'users' ? text.account : pageTitle(resource)}
          </button>
        )}
      </PageHeading>
      {tabs.length ? (
        <PageTabs
          standalone
          page={resource}
          label={pageTitle(resource) + '视图'}
          value={tabs[secondary ? 1 : 0]![0]}
          tabs={tabs}
        >
          {listContent}
        </PageTabs>
      ) : (
        listContent
      )}
      {metadataSource && <MetadataBrowser source={metadataSource} onClose={() => setMetadataSource(null)} />}
      {editing && (
        <EntityEditor
          resource={resource}
          entity={editing.entity}
          creating={editing.creating}
          onClose={() => setEditing(null)}
          onSaved={() => {
            if (secondary) navigate(resource, initialFilter)
          }}
        />
      )}
      {viewing && (
        <Modal
          title={viewingMapping ? text.mappingDetails : referenceLabel(snapshot, resource, viewing.id)}
          description={viewingMapping ? text.descriptions.mappings : undefined}
          onClose={() => setViewing(null)}
          drawer
          wide
          className={viewingMapping ? 'mapping-dialog' : undefined}
        >
          <div className="dialog-body">
            <p className="entity-id">
              {text.id} · {viewing.id}
            </p>
            {views?.has(viewing.id) && <PipelineInspector row={views.get(viewing.id)!} />}
            {viewingMapping ? (
              <MappingDetails mapping={viewingMapping} snapshot={snapshot} />
            ) : (
              <>
                <dl className="entity-details">
                  {definitions[resource].fields
                    .filter((field) => field.kind !== 'password' && (field.visible?.(viewing) ?? true))
                    .map((field) => {
                      const value = pathValue(viewing, field.path)
                      let display = displayValue(snapshot, resource, viewing, field.path)
                      if (
                        resource === 'nodes' &&
                        field.path === 'advertise' &&
                        (!value || /\.xdts\.invalid:\d+$/.test(String(value)))
                      )
                        display = '自动发现'
                      if (field.multiline && Array.isArray(value)) display = value.join('\n') || '—'
                      if (field.kind === 'columns' && Array.isArray(value))
                        display =
                          value
                            .map((item) =>
                              item && typeof item === 'object' && 'source' in item && 'target' in item
                                ? `${String(item.source)} → ${String(item.target)}`
                                : '',
                            )
                            .join('\n') || '—'
                      if (field.kind === 'json') display = JSON.stringify(value ?? {}, null, 2)
                      if (field.kind === 'properties' && value && typeof value === 'object')
                        display =
                          Object.entries(value)
                            .map(([key, item]) => `${key} = ${String(item)}`)
                            .join('\n') || '—'
                      const rendered =
                        resource === 'scripts' && field.path === 'script' ? (
                          <LazyLuaEditor
                            value={typeof value === 'string' ? value : ''}
                            readOnly
                            ariaLabel={field.label}
                          />
                        ) : field.resource &&
                          ['nodes', 'sources'].includes(field.resource) &&
                          readable(field.resource) &&
                          typeof value === 'string' &&
                          value ? (
                          <button className="text-link" onClick={() => navigate(field.resource!, value)}>
                            {display}
                          </button>
                        ) : (
                          display
                        )
                      return (
                        <div key={field.path}>
                          <dt>{field.label}</dt>
                          <dd
                            className={resource === 'scripts' && field.path === 'script' ? 'script-detail' : undefined}
                          >
                            {rendered}
                          </dd>
                        </div>
                      )
                    })}
                </dl>
                {resource === 'nodes' && (viewing as Node).system && (
                  <>
                    <h3>{text.systemInfo}</h3>
                    <dl className="entity-details">
                      {Object.entries((viewing as Node).system!).map(([key, value]) => (
                        <div key={key}>
                          <dt>
                            {(
                              {
                                os: text.os,
                                architecture: text.architecture,
                                cpus: text.cpus,
                                goroutines: text.goroutines,
                                heap_alloc: text.heapAlloc,
                                heap_sys: text.heapSys,
                                uptime_seconds: text.uptime,
                                workers: text.workers,
                                version: text.runtimeVersion,
                              } as Record<string, string>
                            )[key] ?? key}
                          </dt>
                          <dd>{value}</dd>
                        </div>
                      ))}
                    </dl>
                  </>
                )}
              </>
            )}
          </div>
          <div className="dialog-footer">
            <button className="button secondary" aria-label="返回列表" onClick={() => setViewing(null)}>
              {text.close}
            </button>
            {write && (
              <button
                className="button primary"
                disabled={busy}
                onClick={() => {
                  setViewing(null)
                  setEditing({ entity: viewing, creating: false })
                }}
              >
                <Pencil size={16} />
                {text.edit}
              </button>
            )}
          </div>
        </Modal>
      )}
      {deleting && (
        <Modal
          title={`${text.remove} · ${pageTitle(resource)}`}
          description={text.confirmDelete}
          busy={busy}
          persistent
          onClose={() => setDeleting(null)}
        >
          <div className="dialog-body">
            <p>
              <strong>{referenceLabel(snapshot, resource, deleting.id)}</strong>
            </p>
            <p className="mono subtle">{deleting.id}</p>
            {resource === 'nodes' && (deleting as Node).status !== 'ONLINE' && (
              <p className="callout">{text.forceRemoveHint}</p>
            )}
            {actionError && (
              <p role="alert" className="form-error">
                {actionError}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button className="button secondary" autoFocus disabled={busy} onClick={() => setDeleting(null)}>
              {text.cancel}
            </button>
            <button
              className="button destructive"
              disabled={busy}
              onClick={() =>
                void remove(resource, deleting.id).then((ok) => {
                  if (ok) setDeleting(null)
                  else setActionError(useConsole.getState().error)
                })
              }
            >
              {busy ? text.saving : text.remove}
            </button>
            {resource === 'nodes' && (deleting as Node).status !== 'ONLINE' && (
              <button
                className="button destructive"
                disabled={busy}
                onClick={() =>
                  void forceRemoveNode(deleting.id).then((ok) => {
                    if (ok) setDeleting(null)
                    else setActionError(useConsole.getState().error)
                  })
                }
              >
                {text.forceRemove}
              </button>
            )}
          </div>
        </Modal>
      )}
      {resetting && (
        <Modal
          title={`${text.resetNodeCredentials} · ${pageTitle('nodes')}`}
          description={text.confirmResetNodeCredentials}
          busy={busy}
          persistent
          onClose={() => setResetting(null)}
        >
          <div className="dialog-body">
            <p>
              <strong>{referenceLabel(snapshot, 'nodes', resetting.id)}</strong>
            </p>
            <p className="mono subtle">{resetting.id}</p>
            <p className="callout">{text.resetNodeCredentialsHint}</p>
            {actionError && (
              <p role="alert" className="form-error">
                {actionError}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button className="button secondary" autoFocus disabled={busy} onClick={() => setResetting(null)}>
              {text.cancel}
            </button>
            <button
              className="button destructive"
              disabled={busy}
              onClick={() =>
                void resetNodeCredentials(resetting.id).then((ok) => {
                  if (ok) setResetting(null)
                  else setActionError(useConsole.getState().error)
                })
              }
            >
              {busy ? text.resettingNodeCredentials : text.resetNodeCredentialsAction}
            </button>
          </div>
        </Modal>
      )}
      {stateChange && (
        <Modal
          title={`${stateLabel(stateChange.status)} · ${referenceLabel(snapshot, 'channels', stateChange.id)}`}
          description={text.confirmState}
          busy={busy}
          persistent
          onClose={() => setStateChange(null)}
        >
          <div className="dialog-body">
            <p>
              <Badge
                value={String(
                  pathValue(snapshot.channels.find((item) => item.id === stateChange.id) ?? {}, 'status') ||
                    text.pending,
                )}
              />{' '}
              → <Badge value={stateChange.status} />
            </p>
            <p className="callout">
              {stateChange.status === 'START'
                ? text.stateStartHint
                : stateChange.status === 'PAUSE'
                  ? text.statePauseHint
                  : text.stateStopHint}
            </p>
            {actionError && (
              <p role="alert" className="form-error">
                {actionError}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button className="button secondary" autoFocus disabled={busy} onClick={() => setStateChange(null)}>
              {text.cancel}
            </button>
            <button
              className={`button ${stateChange.status === 'STOP' ? 'destructive' : 'primary'}`}
              disabled={busy}
              onClick={() =>
                void changeState(stateChange.id, stateChange.status).then((ok) => {
                  if (ok) setStateChange(null)
                  else setActionError(useConsole.getState().error)
                })
              }
            >
              {busy ? text.saving : stateLabel(stateChange.status)}
            </button>
          </div>
        </Modal>
      )}
      {commandContext && (
        <CommandEditor
          node={commandContext.node}
          initialAction={commandContext.action}
          initialPipeline={commandContext.pipeline}
          initialSource={commandContext.source}
          onClose={() => setCommandContext(null)}
        />
      )}
    </>
  )
}
