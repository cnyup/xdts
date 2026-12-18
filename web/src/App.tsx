import { lazy, Suspense, useCallback, useEffect, useRef, useState } from 'react'
import { useShallow } from 'zustand/react/shallow'
import {
  Bell,
  ChevronDown,
  ChevronRight,
  CircleAlert,
  CircleCheck,
  LogOut,
  Menu,
  PanelLeft,
  RefreshCw,
  Search,
  X,
} from 'lucide-react'
import { subscribeEvents } from './api/events'
import { text, pageTitle } from './i18n'
import type { Resource, User } from './model'
import { formatHash, routeFromHash, useConsole } from './store'
import { useVisibleInterval } from './useVisibleInterval'
import { activeAlarmCount } from './alarm'
import { definitions } from './schema'
import { accessible, navigation } from './navigation'
import { Overview } from './components/Overview'
import { Login } from './components/Login'
import { QuickFind } from './components/QuickFind'
import { PageHeading } from './components/PageHeading'
import { MetricsPage } from './components/Telemetry'
import { AuditPage, CommandsPage, LogsPage, PositionsPage } from './components/ObservationPages'

const RolesPage = lazy(() => import('./components/RolesPage').then((module) => ({ default: module.RolesPage })))
const ResourcePage = lazy(() =>
  import('./components/ResourcePage').then((module) => ({ default: module.ResourcePage })),
)
const TransportPage = lazy(() =>
  import('./components/TransportPage').then((module) => ({ default: module.TransportPage })),
)
const AlarmsPage = lazy(() => import('./components/AlarmsPage').then((module) => ({ default: module.AlarmsPage })))
const FullSyncPage = lazy(() =>
  import('./components/FullSyncPage').then((module) => ({ default: module.FullSyncPage })),
)
const TopologyPage = lazy(() =>
  import('./components/TopologyPage').then((module) => ({ default: module.TopologyPage })),
)

function Loading() {
  return (
    <div className="loading-view" role="status">
      <span>{text.connecting}</span>
      <i />
      <i />
      <i />
    </div>
  )
}

export function App() {
  const { user, ready, initialise, route } = useConsole(useShallow(({ user, ready, initialise, route }) =>
    ({ user, ready, initialise, route }),
  ))
  useEffect(() => {
    void initialise()
  }, [initialise])
  useEffect(() => {
    function syncRoute() {
      const next = routeFromHash(window.location.hash)
      if (!next) return
      const current = useConsole.getState()
      if (current.page !== next.page || current.filter !== next.filter || current.view !== next.view) route(next)
    }
    window.addEventListener('hashchange', syncRoute)
    window.addEventListener('popstate', syncRoute)
    return () => {
      window.removeEventListener('hashchange', syncRoute)
      window.removeEventListener('popstate', syncRoute)
    }
  }, [route])
  if (!ready)
    return (
      <div className="initial-loading">
        <img width="42" height="42" alt="XDTS" src="/assets/xdts.svg" />
        <p>{text.initialising}</p>
      </div>
    )
  return user ? <Workspace key={user.id} user={user} /> : <Login />
}

function Workspace({ user }: { user: User }) {
  const { page, filter, snapshot, updatedAt, loading, error, notice, navigate, refresh, receive, logout, dismiss } =
    useConsole(useShallow(({ page, filter, snapshot, updatedAt, loading, error, notice, navigate, refresh, receive, logout, dismiss }) =>
      ({ page, filter, snapshot, updatedAt, loading, error, notice, navigate, refresh, receive, logout, dismiss })))
  const [menuOpen, setMenuOpen] = useState(false)
  const [compact, setCompact] = useState(() => {
    try {
      return localStorage.getItem('xdts.nav.compact') === 'true'
    } catch {
      return false
    }
  })
  const [groupPreferences, setGroupPreferences] = useState<Record<string, boolean>>(() => {
    try {
      const saved: unknown = JSON.parse(localStorage.getItem('xdts.nav.groups') ?? '{}')
      if (!saved || Array.isArray(saved) || typeof saved !== 'object') return {}
      return Object.fromEntries(Object.entries(saved).filter(([, value]) => typeof value === 'boolean'))
    } catch {
      return {}
    }
  })
  const mobileToggle = useRef<HTMLButtonElement>(null)
  const mobileClose = useRef<HTMLButtonElement>(null)
  const finderToggle = useRef<HTMLButtonElement>(null)
  const main = useRef<HTMLElement>(null)
  const [finding, setFinding] = useState(false)
  const [live, setLive] = useState(typeof EventSource === 'undefined' ? '定时刷新' : '正在连接')
  const alarmCount = activeAlarmCount(snapshot)
  const activeGroup = navigation.find((group) => group.items.some((item) => item.page === page))
  function toggleGroup(id: string, expanded: boolean) {
    const next = { ...groupPreferences, [id]: !expanded }
    setGroupPreferences(next)
    try {
      localStorage.setItem('xdts.nav.groups', JSON.stringify(next))
    } catch {
      /* 仅本次生效 */
    }
  }
  const closeMobileMenu = useCallback(() => {
    setMenuOpen(false)
    window.requestAnimationFrame(() => mobileToggle.current?.focus({ preventScroll: true }))
  }, [])
  function toggleSize() {
    setCompact(!compact)
    try {
      localStorage.setItem('xdts.nav.compact', String(!compact))
    } catch {
      /* 仅本次生效 */
    }
  }
  useEffect(() => {
    function keyDown(event: KeyboardEvent) {
      if (event.key === 'Escape' && menuOpen) closeMobileMenu()
      if (
        (event.ctrlKey || event.metaKey) &&
        event.key.toLowerCase() === 'k' &&
        !document.querySelector('[role="dialog"]')
      ) {
        event.preventDefault()
        setMenuOpen(false)
        setFinding(true)
      }
    }
    const desktop = window.matchMedia?.('(min-width:961px)')
    function closeMenu() {
      setMenuOpen(false)
    }
    desktop?.addEventListener('change', closeMenu)
    window.addEventListener('keydown', keyDown)
    return () => {
      window.removeEventListener('keydown', keyDown)
      desktop?.removeEventListener('change', closeMenu)
    }
  }, [closeMobileMenu, menuOpen])
  useEffect(() => {
    if (menuOpen) mobileClose.current?.focus()
  }, [menuOpen])
  useEffect(() => {
    if (!notice) return
    const timer = window.setTimeout(dismiss, 6000)
    return () => window.clearTimeout(timer)
  }, [notice, dismiss])
  useEffect(() => {
    document.title = pageTitle(page) + ' · ' + text.appName
    document.documentElement.scrollTop = 0
    document.querySelector('.sidebar [aria-current]')?.scrollIntoView?.({ block: 'nearest' })
    return () => {
      document.title = 'XDTS · 数据同步控制台'
    }
  }, [page])
  useEffect(
    () =>
      subscribeEvents(
        (patch, initial) => {
          receive(patch, initial)
          setLive('实时更新')
        },
        () => {
          setLive('正在重连')
          void refresh()
        },
      ),
    [receive, refresh],
  )
  useVisibleInterval(() => void refresh(), live === '实时更新' ? 60000 : 5000)
  function content() {
    if (!accessible(page, user.role, snapshot.roles))
      return (
        <>
          <PageHeading page={page} />
          <section className="panel workspace-message">
            <p role="alert">当前账号没有访问此页面的权限。</p>
            <a className="button secondary" href={formatHash('overview', '')}>返回工作台</a>
          </section>
        </>
      )
    if (page in definitions) return <ResourcePage resource={page as Resource} />
    if (page === 'overview') return <Overview />
    const views = {
      roles: <RolesPage />,
      fullsync: <FullSyncPage />,
      topology: <TopologyPage snapshot={snapshot} />,
      transport: <TransportPage />,
      metrics: <MetricsPage />,
      logs: <LogsPage />,
      positions: <PositionsPage />,
      commands: <CommandsPage />,
      audit: <AuditPage />,
      alarms: <AlarmsPage />,
    }
    return (
      <>
        <PageHeading page={page} />
        {views[page as keyof typeof views]}
      </>
    )
  }
  return (
    <div className={compact ? 'app-layout nav-compact' : 'app-layout'}>
      <a
        className="skip-link"
        href="#main-content"
        onClick={(e) => {
          e.preventDefault()
          document.getElementById('main-content')?.focus()
        }}
      >
        {text.skip}
      </a>
      {menuOpen && <div aria-hidden="true" className="mobile-overlay" onClick={closeMobileMenu} />}
      <aside className={'sidebar' + (menuOpen ? ' sidebar-open' : '')} id="navigation">
        <div className="sidebar-heading">
          <a className="wordmark" aria-label="XDTS 运行总览" href={formatHash('overview', '')} onClick={() => setMenuOpen(false)}>
            <img width="32" height="32" alt="" src="/assets/xdts.svg" />
            <span>XDTS</span>
          </a>
          <button ref={mobileClose} className="icon-button sidebar-close" aria-label="关闭导航" onClick={closeMobileMenu}>
            <X size={18} />
          </button>
        </div>
        <nav aria-label="主导航">
          {navigation.map((group) => {
            const items = group.items.filter((item) => accessible(item.page, user.role, snapshot.roles))
            if (!items.length) return null
            const active = group.id === activeGroup?.id
            const expanded = active || (compact && !menuOpen) || (groupPreferences[group.id] ?? !group.collapsed)
            const groupAlarmCount = group.id === 'operations' && items.some((item) => item.page === 'alarms') ? alarmCount : 0
            return (
              <div className="nav-group" key={group.id}>
                <button
                  className="nav-group-title"
                  aria-expanded={expanded}
                  aria-controls={'nav-' + group.id}
                  disabled={active}
                  onClick={() => toggleGroup(group.id, expanded)}
                >
                  <span>{group.label}</span>
                  {!expanded && groupAlarmCount > 0 && <small aria-label={`${groupAlarmCount} 条未恢复告警`}>{groupAlarmCount}</small>}
                  <ChevronDown size={13} />
                </button>
                <div id={'nav-' + group.id} hidden={!expanded}>
                  {items.map((item) => (
                    <a
                      key={item.page}
                      href={formatHash(item.page, '')}
                      className="nav-link"
                      aria-label={pageTitle(item.page)}
                      title={pageTitle(item.page)}
                      aria-current={item.page === page ? 'page' : undefined}
                      onClick={(event) => {
                        if (!menuOpen || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return
                        setMenuOpen(false)
                        window.requestAnimationFrame(() => main.current?.focus({ preventScroll: true }))
                      }}
                    >
                      <item.icon size={17} />
                      <span>{pageTitle(item.page)}</span>
                      {item.page === 'alarms' && alarmCount > 0 && <small>{alarmCount}</small>}
                    </a>
                  ))}
                </div>
              </div>
            )
          })}
        </nav>
        <div className="sidebar-footer">
          <span className="avatar">{user.username.slice(0, 1).toUpperCase()}</span>
          <div>
            <strong>{user.real_name || user.username}</strong>
            <small>
              {snapshot.roles.find((r) => r.id === user.role)?.name ?? text.options[user.role] ?? user.role}
            </small>
          </div>
          <button className="icon-button" aria-label={text.logout} title={text.logout} onClick={() => void logout()}>
            <LogOut size={17} />
          </button>
        </div>
      </aside>
      <div className="main-layout" inert={menuOpen}>
        <header className="topbar">
          <div className="topbar-breadcrumb">
            <button
              ref={mobileToggle}
              className="icon-button mobile-menu"
              aria-controls="navigation"
              aria-expanded={menuOpen}
              aria-label="打开导航"
              onClick={() => setMenuOpen(true)}
            >
              <Menu size={20} />
            </button>
            <button
              className="icon-button desktop-menu"
              aria-label={compact ? '展开导航' : '收起导航'}
              aria-expanded={!compact}
              onClick={toggleSize}
            >
              <PanelLeft size={18} />
            </button>
            <span>{activeGroup?.label}</span>
            <ChevronRight size={14} />
            <strong>{pageTitle(page)}</strong>
          </div>
          <div className="topbar-meta">
            <button ref={finderToggle} className="launch-find" onClick={() => setFinding(true)} aria-label="快速查找" aria-haspopup="dialog">
              <Search size={16} />
              <span>查找页面或资源</span>
              <kbd>⌘ / Ctrl K</kbd>
            </button>
            <time className="last-update" dateTime={updatedAt}>
              {updatedAt && '更新于 ' + new Date(updatedAt).toLocaleTimeString('zh-CN', { hour12: false })}
            </time>
            <span
              className="live"
              title={
                text.version +
                ' ' +
                snapshot.revision +
                ' · ' +
                text.updated +
                ' ' +
                (updatedAt ? new Date(updatedAt).toLocaleString() : '等待更新')
              }
              data-live={live === '实时更新'}
            >
              <i className="status-dot" />
              {live}
            </span>
            <button
              className={'icon-button' + (loading ? ' spinning' : '')}
              aria-label={text.refresh}
              title={text.refresh}
              disabled={loading}
              onClick={() => void refresh(true)}
            >
              <RefreshCw size={17} />
            </button>
            <button
              hidden={!accessible('alarms', user.role, snapshot.roles)}
              className="icon-button alarm-bell"
              aria-label={'未恢复告警 ' + alarmCount}
              title={text.activeAlarms}
              onClick={() => navigate('alarms', 'ALARMING')}
            >
              <Bell size={18} />
              {alarmCount > 0 && <b>{alarmCount > 99 ? '99+' : alarmCount}</b>}
            </button>
          </div>
        </header>
        <main ref={main} id="main-content" tabIndex={-1} aria-label={pageTitle(page)}>
          {(error || notice) && (
            <div className={'notification' + (error ? ' notification-error' : '')} role={error ? 'alert' : 'status'}>
              {error ? <CircleAlert size={19} /> : <CircleCheck size={19} />}
              <span>{error || notice}</span>
              {!error && notice === text.successCommand && accessible('commands', user.role, snapshot.roles) && (
                <button className="text-link small" onClick={() => navigate('commands')}>
                  {text.viewCommands}
                </button>
              )}
              <button className="icon-button" aria-label={text.close} onClick={dismiss}>
                <X size={17} />
              </button>
            </div>
          )}
          {!updatedAt ? (
            loading ? (
              <Loading />
            ) : (
              <button className="button secondary" onClick={() => void refresh(true)}>
                {text.retry}
              </button>
            )
          ) : (
            <div key={page + '/' + filter} className="page-view">
              <Suspense fallback={<Loading />}>{content()}</Suspense>
            </div>
          )}
        </main>
      </div>
      {finding && <QuickFind trigger={finderToggle} onClose={() => setFinding(false)} />}
    </div>
  )
}
