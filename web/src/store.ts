import { analyzeTopology } from './topology'
import type { Pipeline } from './model'
import { create } from 'zustand'
import { ApiError, downloadNodeDeployment, errorMessage, request, requestWithHeaders } from './api'
import { emptySnapshot, normalizeSnapshot, resourcePath } from './model'
import type { AccessRole, ChannelState, Command, CommandInput, Entity, Page, Resource, Revision, Snapshot, User } from './model'
import { text } from './i18n'

const pages = new Set<string>(['roles', 'fullsync', 'topology', 'overview', 'consistency_checks', 'transport', 'metrics', 'logs', 'positions', 'commands', 'audit', 'channels', 'pipelines', 'mappings', 'nodes', 'sources', 'scripts', 'users', 'alarm_rules', 'notification_receivers', 'alarms'])
const snapshotCollections = (Object.keys(emptySnapshot) as (keyof Snapshot)[]).filter(key => key !== 'revision')

interface ConsoleRoute {page: Page; filter: string; view: string}

/** 解析页面与筛选参数，未知页面回退到总览。 */
export function parseHash(hash: string): ConsoleRoute {
  const [path = '', query = ''] = hash.replace(/^#\/?/, '').split('?')
  const page = pages.has(path) ? path as Page : 'overview'
  const params = new URLSearchParams(query)
  return { page, filter: params.get('filter') ?? '', view: params.get('view') ?? '' }
}

/** 解析要路由的 location.hash；不是路由的 hash（例如跳过链接的 #main-content）返回 null，交给浏览器处理而不是跳回概览。 */
export function routeFromHash(hash: string): ConsoleRoute | null {
  if (hash !== '' && hash !== '#' && !hash.startsWith('#/')) return null
  return parseHash(hash)
}

export function formatHash(page: Page, filter: string, view = ''): string {
  const params = new URLSearchParams()
  if (filter) params.set('filter', filter)
  if (view) params.set('view', view)
  return `#/${page}${params.size ? '?' + params.toString() : ''}`
}

function initialRoute(): ConsoleRoute {
  try { return parseHash(window.location.hash) } catch { return { page: 'overview', filter: '', view: '' } }
}

interface ConsoleState extends ConsoleRoute {
  receive: (patch: Partial<Snapshot>, initial: boolean) => void
  user: User | null; ready: boolean; snapshot: Snapshot; loading: boolean; busy: boolean; notice: string; error: string; updatedAt: string; refreshVersion: number
  initialise: () => Promise<void>; login: (username: string, password: string) => Promise<void>; logout: () => Promise<void>; refresh: (explicit?: boolean, queue?: boolean) => Promise<void>
  navigate: (page: Page, filter?: string, view?: string, replace?: boolean) => void; route: (location: ConsoleRoute) => void; dismiss: () => void; notify: (notice: string) => void; mutate: (resource: Resource, entity: Entity, creating: boolean, revision: Revision) => Promise<Entity | undefined>
  remove: (resource: Resource, id: string) => Promise<boolean>; forceRemoveNode: (id: string) => Promise<boolean>; channelState: (id: string, status: ChannelState) => Promise<boolean>
  command: (nodeID: string, body: CommandInput, inlineResult?: boolean) => Promise<string | undefined>
  saveRole: (role: AccessRole, revision: Revision, remove?: boolean) => Promise<boolean>
  runCheck: (id: string) => Promise<boolean>
  repairCheck: (id: string, tables: string[], deleteExtra: boolean) => Promise<boolean>
  downloadNode: (nodeID: string) => Promise<void>; resetNodeCredentials: (nodeID: string) => Promise<boolean>
}

// loadSnapshot 取快照；响应不是对象（反向代理的回退页、被截断的响应……）时报“响应无效”，不让 TypeError 的原文进横幅。
async function loadSnapshot(signal: AbortSignal): Promise<Snapshot> {
  const { data: body, headers } = await requestWithHeaders<unknown>('/snapshot', 'POST', { compact: true }, { signal })
  if (body === null || typeof body !== 'object' || Array.isArray(body)) throw new ApiError(200, text.invalidResponse)
  // JSON 数值超过 JS 安全整数上限时会被舍入，更新必须原样带回服务端给出的 uint64。
  const snapshot = body as Snapshot
  const revision = headers.get('X-XDTS-Revision')
  if (revision !== null) snapshot.revision = revision
  else if (!Number.isSafeInteger(snapshot.revision)) throw new ApiError(200, text.invalidResponse)
  return snapshot
}

export const useConsole = create<ConsoleState>((set, get) => {
  // refresh 失败时留在横幅里的那条错误；下一次刷新成功后只收回它自己的横幅，保存、删除等操作留下的提示不动。
  let refreshFailure = ''
  // 保存、命令之后的刷新撞上在途的刷新时，等在途的结束后补做：在途的那次可能读在保存之前。
  let queuedRefresh: { explicit: boolean } | null = null
  // 记录 HTTP 刷新期间由 SSE 替换的集合，包括被清空的集合。
  let refreshCollections: Set<keyof Snapshot> | null = null
  // 会话切换时，即使再次登录同一账号，在途请求的完成回调也不能修改新会话。
  let session = new AbortController()
  function changeSession() {
    session.abort()
    session = new AbortController()
    refreshFailure = ''
    queuedRefresh = null
    refreshCollections = null
    set({ loading: false, busy: false, notice: '', error: '', updatedAt: '', refreshVersion: 0 })
    return session.signal
  }
  function failure(signal: AbortSignal, error: unknown) {
    if (signal.aborted) return
    if (error instanceof ApiError && error.status === 401) {
      changeSession()
      set({ user: null, snapshot: emptySnapshot, ready: true })
    }
    set({ error: errorMessage(error) })
  }
  async function perform<T>(operation: (signal: AbortSignal) => Promise<T>, notice: string, refresh = true) {
    if (get().busy) return
    const { signal } = session
    set({ busy: true, error: '', notice: '' })
    try {
      const result = await operation(signal)
      if (signal.aborted) return
      if (notice) set({ notice })
      if (refresh) await get().refresh(false, true)
      if (!signal.aborted) return result
    } catch (error) { failure(signal, error) }
    finally { if (!signal.aborted) set({ busy: false }) }
  }
  async function write(path: string, method: string, body: unknown, notice: string, revision?: Revision) {
    return await perform(async signal => {
      await request(path, method, body, { signal, revision })
      return true
    }, notice) ?? false
  }
  return {
    user: null, ready: false, snapshot: emptySnapshot, ...initialRoute(), loading: false, busy: false, notice: '', error: '', updatedAt: '', refreshVersion: 0,
    receive(patch, initial) {
      const { user, snapshot } = get()
      if (!user) return
      const revision = patch.revision ?? (initial ? 0 : snapshot.revision)
      if (!/^\d+$/.test(String(revision)) || BigInt(revision) < BigInt(snapshot.revision)) return
      const next = normalizeSnapshot({ ...patch, revision }, initial ? emptySnapshot : snapshot)
      if (refreshCollections) {
        for (const key of snapshotCollections) {
          if (initial || Object.hasOwn(patch, key)) refreshCollections.add(key)
        }
      }
      set({ snapshot: next, updatedAt: new Date().toISOString() })
    },
    async initialise() {
      const signal = changeSession()
      try {
        const user = await request<User>('/session', 'POST', undefined, { signal })
        if (signal.aborted) return
        set({ user })
        await get().refresh()
      } catch (error) { if (!(error instanceof ApiError && error.status === 401)) failure(signal, error) }
      finally { if (!signal.aborted) set({ ready: true }) }
    },
    async login(username, password) {
      const signal = changeSession()
      set({ busy: true, user: null, snapshot: emptySnapshot })
      try {
        await request('/login', 'POST', { username, password }, { signal })
        if (signal.aborted) return
        const user = await request<User>('/session', 'POST', undefined, { signal })
        if (signal.aborted) return
        set({ user })
        await get().refresh()
      } catch (error) { failure(signal, error) }
      finally { if (!signal.aborted) set({ busy: false, ready: true }) }
    },
    async logout() {
      const signal = changeSession()
      set({ busy: true, user: null, snapshot: emptySnapshot, filter: '' })
      try { await request('/logout', 'POST', {}, { signal }) }
      catch (error) { failure(signal, error) }
      finally { if (!signal.aborted) set({ busy: false }) }
    },
    async refresh(explicit = false, queue = false) {
      if (!get().user) return
      if (get().loading) {
        if (queue) queuedRefresh = { explicit: explicit || (queuedRefresh?.explicit ?? false) }
        return
      }
      const { signal } = session
      const liveCollections = new Set<keyof Snapshot>()
      refreshCollections = liveCollections
      set({ loading: true })
      try {
        const snapshot = await loadSnapshot(signal)
        if (signal.aborted) return
        const current = get().snapshot
        const revision = BigInt(snapshot.revision)
        const currentRevision = BigInt(current.revision)
        if (revision < currentRevision) return
        const next = normalizeSnapshot(snapshot)
        // 配置版本相同时，保留刷新期间收到的实时集合，其余集合使用 HTTP 结果。
        if (revision === currentRevision) {
          for (const key of liveCollections) Object.assign(next, { [key]: current[key] })
        }
        set({ snapshot: next, updatedAt: new Date().toISOString(),
          refreshVersion: get().refreshVersion + Number(explicit) })
        if (refreshFailure && get().error === refreshFailure) set({ error: '' })
        refreshFailure = ''
      } catch (error) {
        failure(signal, error)
        if (!signal.aborted) refreshFailure = get().error
      } finally {
        if (!signal.aborted) {
          refreshCollections = null
          set({ loading: false })
          const next = queuedRefresh
          queuedRefresh = null
          if (next) void get().refresh(next.explicit)
        }
      }
    },
    navigate(page, filter = '', view = '', replace = false) {
      const hash = formatHash(page, filter, view)
      try {
        if (window.location.hash !== hash) {
          if (replace) window.history.replaceState(null, '', hash)
          else window.history.pushState(null, '', hash)
        }
      } catch { /* 历史不可用时仅更新内存路由 */ }
      set({ page, filter, view })
    },
    route: location => set(location), dismiss: () => set({ notice: '', error: '' }), notify: notice => set({ notice, error: '' }),
    mutate: async (resource, entity, creating, revision) => {
      if (resource === 'pipelines') {
        const edges = get().snapshot.pipelines.filter(p => creating || p.id !== entity.id)
        const { error } = analyzeTopology([...edges, entity as Pipeline])
        if (error) { set({ error, notice: '' }); return undefined }
      }
      const path = `/${resourcePath(resource)}${creating ? '' : `/${encodeURIComponent(entity.id)}`}`
      return perform(signal => request<Entity>(path, creating ? 'POST' : 'PUT', entity, { signal, revision: !creating || resource === 'pipelines' ? revision : undefined }),
        creating && resource === 'nodes' ? text.nodeCreated : text.successSaved)
    },
    saveRole(role, revision, remove = false) {
      const path = role.id ? '/roles/' + encodeURIComponent(role.id) : '/roles'
      return write(path, remove ? 'DELETE' : role.id ? 'PUT' : 'POST', remove ? undefined : role,
        remove ? text.successDeleted : text.successSaved, revision)
    },
    async downloadNode(id) {
      await perform(signal => downloadNodeDeployment(id, signal), text.nodePackageDownloaded, false)
    },
    remove: (resource, id) => write(`/${resourcePath(resource)}/${encodeURIComponent(id)}`, 'DELETE', undefined, text.successDeleted),
    // 强制删除跳过节点对空配置的确认，服务端只对不在线的节点接受。
    forceRemoveNode: id => write(`/nodes/${encodeURIComponent(id)}/force-delete`, 'POST', undefined, text.successDeleted),
    // 重置凭据由服务端删除该节点的证书记录与注册令牌，节点立刻不能再通过认证；要让它重新上线，须重新生成部署包并重新部署。
    resetNodeCredentials: id => write(`/nodes/${encodeURIComponent(id)}/reset-credentials`, 'POST', undefined, text.nodeCredentialsReset),
    channelState(id, status) { return write(`/channels/${encodeURIComponent(id)}/state`, 'POST', { status }, text.successState) },
    command: (nodeID, body, inlineResult = false) => perform(async signal => {
      const command = await request<Command>(`/nodes/${encodeURIComponent(nodeID)}/commands`, 'POST', body, { signal, revision:get().snapshot.revision })
      if (!command?.id) throw new ApiError(200, text.invalidResponse)
      return command.id
    }, inlineResult ? '' : text.successCommand),
    runCheck: id => write(`/consistency-checks/${encodeURIComponent(id)}/run`, 'POST', {}, text.checkStarted),
    repairCheck: (id, tables, deleteExtra) => tables.length
      ? write(`/consistency-checks/${encodeURIComponent(id)}/repair`, 'POST', { tables, delete_extra: deleteExtra }, text.repairStarted)
      : Promise.resolve(false),
  }
})
