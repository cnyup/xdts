import { useShallow } from 'zustand/react/shallow'
import { PageTabs } from './PageTabs'
import { useState } from 'react'
import { Plus, ShieldCheck } from 'lucide-react'
import type { Access, AccessRole, Page, Revision, User } from '../model'
import { text, pageTitle } from '../i18n'
import { useConsole } from '../store'
import { CancelEdit, Modal, Badge } from './UI'
import type { TableColumn } from './UI'
import { FilterSelect, ResetFilters, SearchField } from './Filters'
import { PagedTable } from './Telemetry'
import '../styles/task-actions.css'

const featureGroups: { label: string; pages: Page[] }[] = [
  { label: '同步配置', pages: ['pipelines', 'channels', 'mappings', 'sources', 'nodes', 'scripts'] },
  { label: '同步操作', pages: ['fullsync', 'consistency_checks', 'commands', 'positions'] },
  { label: '监控与排障', pages: ['alarms', 'logs', 'metrics'] },
  { label: '告警设置与审计', pages: ['alarm_rules', 'notification_receivers', 'audit'] },
]
const features = featureGroups.flatMap((group) => group.pages)
const readOnly = new Set<Page>(['nodes', 'metrics', 'logs', 'alarms', 'audit'])
const builtin = [
  ['ADMIN', '管理全部资源、设备凭据、用户和角色'],
  ['OPERATOR', '管理同步任务和告警规则，执行节点命令'],
  ['VIEWER', '只读查看同步配置、运行记录及审计'],
].map(
  ([id, description]): AccessRole => ({
    id: id!,
    name: text.options[id!]!,
    description: description!,
    permissions: Object.fromEntries(
      features.map((key) => [
        key,
        id === 'VIEWER' ||
        (key !== 'nodes' && readOnly.has(key)) ||
        (id === 'OPERATOR' && (key === 'notification_receivers' || key === 'nodes'))
          ? 'read'
          : 'write',
      ]),
    ),
  }),
)

function RoleEditor({
  role,
  revision,
  locked,
  onClose,
}: {
  role: AccessRole
  revision: Revision
  locked: boolean
  onClose: () => void
}) {
  const [draft, setDraft] = useState(role)
  const [review, setReview] = useState(false)
  const [error, setError] = useState('')
  const users = useConsole(s => s.snapshot.users)
  const busy = useConsole(s => s.busy)
  const saveRole = useConsole(s => s.saveRole)
  const assigned = users.filter((u) => u.role === role.id)
  const grants = draft.permissions
  function change(pages: Page[], value: Access | '') {
    setDraft((current) => {
      const permissions = { ...current.permissions }
      for (const page of pages) {
        if (value) permissions[page] = value
        else delete permissions[page]
      }
      if (permissions.fullsync) {
        permissions.pipelines ??= 'read'
        permissions.commands ??= 'read'
      }
      return { ...current, permissions }
    })
  }
  async function submit() {
    if (!review) {
      setReview(true)
      return
    }
    if (await saveRole({ ...draft, name: draft.name.trim() }, revision)) onClose()
    else setError(useConsole.getState().error)
  }
  const title = locked ? role.name + ' · 内置角色' : role.id ? '编辑角色' : '新建角色'
  return (
    <Modal
      title={review ? '确认角色权限' : title}
      drawer={!review}
      wide={!review}
      persistent
      onClose={
        review
          ? () => {
              setReview(false)
              setError('')
            }
          : onClose
      }
      dirty={!locked && !review && draft !== role}
      busy={busy}
      description={
        review
          ? '请核对权限范围。已有成员的会话将在更新后失效。'
          : '读写包含查看、配置及对应运维操作，未授权的功能默认不可访问。'
      }
    >
      <form
        onSubmit={(event) => {
          event.preventDefault()
          void submit()
        }}
      >
        <div className="dialog-body">
          {review ? (
            <>
              <h3>
                {draft.name} · {assigned.length} 名成员
              </h3>
              {(['write', 'read'] as const).map((level) => (
                <p className="role-summary" key={level}>
                  <strong>{level === 'write' ? '读写' : '只读'}</strong>
                  {features
                    .filter((f) => grants[f] === level)
                    .map(pageTitle)
                    .join('、') || '无'}
                </p>
              ))}
            </>
          ) : (
            <>
              <div className="form-grid">
                <div className="form-field">
                  <label htmlFor="role-name">角色名称</label>
                  <input
                    id="role-name"
                    required
                    maxLength={100}
                    disabled={locked}
                    value={draft.name}
                    onChange={(e) => setDraft({ ...draft, name: e.target.value })}
                  />
                </div>
                <div className="form-field">
                  <label htmlFor="role-desc">职责说明</label>
                  <input
                    id="role-desc"
                    maxLength={240}
                    disabled={locked}
                    value={draft.description}
                    onChange={(e) => setDraft({ ...draft, description: e.target.value })}
                  />
                </div>
              </div>
              <p className="callout">
                {role.id === 'ADMIN'
                  ? '管理员可管理用户、角色、设备注册与 P2P 网络。'
                  : '用户、角色、P2P 网络及设备注册仅向管理员开放。全量同步需要同时读取管道和命令记录。'}
              </p>
              {featureGroups.map(({ label, pages }) => {
                const writeCount = pages.filter((page) => grants[page] === 'write').length
                const readCount = pages.filter((page) => grants[page] === 'read').length
                return (
                  <details key={label} className="config-fold">
                    <summary>{label} <span className="role-grant-count">{writeCount + readCount ? `读写 ${writeCount} · 只读 ${readCount}` : '未授权'}</span></summary>
                    <div className="role-grant-group">
                      {!locked && (
                        <button
                          type="button"
                          className="button secondary small"
                          disabled={busy || readCount === pages.length}
                          onClick={() => change(pages, 'read')}
                        >
                          将本组全部设为只读
                        </button>
                      )}
                      <div className="grant-grid">
                        {pages.map((key) => (
                          <div key={key}>
                            <span>{pageTitle(key)}</span>
                            <div className="segments" role="group" aria-label={pageTitle(key)}>
                              {(['', 'read', 'write'] as const).map((value) => (
                                <button
                                  key={value}
                                  type="button"
                                  aria-pressed={(grants[key] ?? '') === value}
                                  disabled={
                                    busy || locked ||
                                    (value === 'write' && readOnly.has(key)) ||
                                    (!value && !!grants.fullsync && (key === 'pipelines' || key === 'commands'))
                                  }
                                  onClick={() => change([key], value)}
                                >
                                  {value === 'write' ? '读写' : value ? '只读' : '无'}
                                </button>
                              ))}
                            </div>
                          </div>
                        ))}
                      </div>
                    </div>
                  </details>
                )
              })}
            </>
          )}
          {error && (
            <p role="alert" className="form-error">
              {error}
            </p>
          )}
        </div>
        <div className="dialog-footer">
          {review ? (
            <button
              type="button"
              className="button secondary"
              disabled={busy}
              onClick={() => {
                setReview(false)
                setError('')
              }}
            >
              返回修改
            </button>
          ) : locked ? (
            <button className="button secondary" type="button" onClick={onClose}>
              返回列表
            </button>
          ) : (
            <CancelEdit busy={busy} />
          )}
          {!locked && (
            <button className="button primary" disabled={busy || !draft.name.trim() || !Object.keys(grants).length}>
              {review ? '确认保存' : '核对权限'}
            </button>
          )}
        </div>
      </form>
    </Modal>
  )
}

export function RolesPage() {
  const snapshot = useConsole(useShallow(({ snapshot: { roles, users, revision } }) => ({ roles, users, revision })))
  const { user, busy, saveRole, mutate, navigate } = useConsole(useShallow(({ user, busy, saveRole, mutate, navigate }) => ({ user, busy, saveRole, mutate, navigate })))
  const [editor, setEditor] = useState<{ role: AccessRole; revision: Revision }>()
  const [deleting, setDeleting] = useState<{ role: AccessRole; revision: Revision }>()
  const [assign, setAssign] = useState<{ user: User; role: AccessRole; revision: Revision }>()
  const members = useConsole((s) => s.view === 'members')
  const [roleSearch, setRoleSearch] = useState('')
  const [memberSearch, setMemberSearch] = useState('')
  const search = members ? memberSearch : roleSearch
  const setSearch = members ? setMemberSearch : setRoleSearch
  const [selected, setSelected] = useState('')
  const [error, setError] = useState('')
  if (user?.role !== 'ADMIN') return null
  const roles = [...builtin, ...snapshot.roles]
  const options = roles.map((role) => ({ value: role.id, label: role.name }))
  const term = search.trim().toLowerCase()
  const isBuiltIn = (role: AccessRole) => builtin.some((r) => r.id === role.id)
  function edit(role: AccessRole) {
    setEditor({ role, revision: snapshot.revision })
  }
  function showMembers(id: string) {
    setMemberSearch('')
    setSelected(id)
    navigate('roles', '', 'members')
  }
  const columns: TableColumn<AccessRole>[] = [
    {
      title: '角色名称',
      render: (r) => (
        <div className="entity-name">
          <strong>{r.name}</strong>
          <span>{r.description}</span>
        </div>
      ),
    },
    { title: '类型', render: (r) => (isBuiltIn(r) ? '内置' : '自定义') },
    {
      title: '功能权限',
      render: (r) => {
        const values = Object.values(r.permissions)
        return (
          <span>
            读写 {values.filter((v) => v === 'write').length} · 只读 {values.filter((v) => v === 'read').length}
          </span>
        )
      },
    },
    {
      title: '成员',
      render: (r) => (
        <button className="text-link" onClick={() => showMembers(r.id)}>
          {snapshot.users.filter((u) => u.role === r.id).length} 人
        </button>
      ),
    },
    {
      title: text.actions,
      render: (r) => (
        <div className="row-actions">
          <button className="text-link" onClick={() => edit(r)}>
            {isBuiltIn(r) ? '查看权限' : '编辑权限'}
          </button>
          {!isBuiltIn(r) && (
            <button
              className="text-link danger"
              disabled={busy || snapshot.users.some((u) => u.role === r.id)}
              title="先移出所有成员才能删除"
              onClick={() => {
                setError('')
                setDeleting({ role: r, revision: snapshot.revision })
              }}
            >
              {text.remove}
            </button>
          )}
        </div>
      ),
    },
  ]
  const memberColumns: TableColumn<User>[] = [
    {
      title: text.account,
      render: (u) => (
        <div className="entity-name">
          <strong>{u.username}</strong>
          <span>{u.real_name}</span>
        </div>
      ),
    },
    { title: text.department, render: (u) => u.department || '—' },
    { title: text.status, render: (u) => <Badge value={u.enabled ? 'ENABLED' : 'DISABLED'} /> },
    {
      title: '所属角色',
      render: (u) => (
        <select
          className="member-role"
          aria-label={u.username + ' 的角色'}
          value={u.role}
          disabled={busy || u.id === user.id}
          onChange={(e) => {
            const role = roles.find((r) => r.id === e.target.value)
            if (role) {
              setError('')
              setAssign({ user: u, role, revision: snapshot.revision })
            }
          }}
        >
          {options.map((item) => (
            <option key={item.value} value={item.value}>
              {item.label}
            </option>
          ))}
        </select>
      ),
    },
  ]
  async function confirm() {
    if (deleting && (await saveRole(deleting.role, deleting.revision, true))) {
      setDeleting(undefined)
      return
    }
    if (assign) {
      const { id, username, real_name, department, enabled } = assign.user
      if (
        await mutate(
          'users',
          { id, username, real_name, department, enabled, role: assign.role.id },
          false,
          assign.revision,
        )
      ) {
        setAssign(undefined)
        return
      }
    }
    setError(useConsole.getState().error)
  }
  return (
    <section className="panel">
      <PageTabs
        page="roles"
        label="角色管理视图"
        value={members ? 'members' : 'permissions'}
        tabs={[
          ['permissions', '角色与权限'],
          ['members', '成员分配'],
        ]}
        hint="每个账号使用一个角色"
      >
        <div className="table-toolbar">
          <SearchField
            label={members ? '搜索账号、姓名或部门' : '搜索角色名称或职责'}
            value={search}
            onChange={setSearch}
          />
          {members && <FilterSelect label="所属角色" value={selected} options={options} onChange={setSelected} />}
          <ResetFilters
            active={!!(search || (members && selected))}
            onReset={() => {
              setSearch('')
              if (members) setSelected('')
            }}
          />
          <span className="toolbar-space" />
          {members ? (
            <button className="button secondary" onClick={() => navigate('users')}>
              用户管理
            </button>
          ) : (
            <button
              className="button primary"
              onClick={() => edit({ id: '', name: '', description: '', permissions: {} })}
            >
              <Plus size={15} />
              新建角色
            </button>
          )}
        </div>
        {members ? (
          <PagedTable
            key="members"
            columns={memberColumns}
            rows={snapshot.users.filter(
              (u) =>
                (!selected || selected === u.role) &&
                [u.username, u.real_name, u.department].join(' ').toLowerCase().includes(term),
            )}
            rowKey={(u) => u.id}
            resetKey={JSON.stringify([term, selected])}
          />
        ) : (
          <PagedTable
            key="roles"
            columns={columns}
            rows={roles.filter((role) => [role.name, role.description, role.id].join(' ').toLowerCase().includes(term))}
            rowKey={(r) => r.id}
            resetKey={term}
          />
        )}
      </PageTabs>
      {editor && <RoleEditor {...editor} locked={isBuiltIn(editor.role)} onClose={() => setEditor(undefined)} />}
      {(deleting || assign) && (
        <Modal
          busy={busy}
          title={assign ? '确认调整成员角色' : '确认删除角色'}
          onClose={() => {
            setDeleting(undefined)
            setAssign(undefined)
          }}
          persistent
        >
          <div className="dialog-body">
            <p>
              {assign
                ? '将 ' +
                  assign.user.username +
                  ' 的角色从「' +
                  roles.find((r) => r.id === assign.user.role)?.name +
                  '」调整为「' +
                  assign.role.name +
                  '」。该账号需要重新登录。'
                : '删除角色「' + deleting?.role.name + '」后无法恢复。'}
            </p>
            {error && (
              <p className="form-error" role="alert">
                {error}
              </p>
            )}
          </div>
          <div className="dialog-footer">
            <button
              className="button secondary"
              disabled={busy}
              onClick={() => {
                setDeleting(undefined)
                setAssign(undefined)
              }}
            >
              {text.cancel}
            </button>
            <button
              className={assign ? 'button primary' : 'button destructive'}
              disabled={busy}
              onClick={() => void confirm()}
            >
              <ShieldCheck size={16} />
              {assign ? '确认调整' : '确认删除'}
            </button>
          </div>
        </Modal>
      )}
    </section>
  )
}
