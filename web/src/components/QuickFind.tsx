import { ChevronRight, Search } from 'lucide-react'
import { useId, useState } from 'react'
import type { RefObject } from 'react'
import type { Page } from '../model'
import { accessible, navigation, summaries } from '../navigation'
import { useConsole } from '../store'
import { pageTitle } from '../i18n'
import { Modal } from './UI'

const shortcuts: Page[] = ['pipelines', 'fullsync', 'sources', 'nodes', 'logs', 'alarms']
const resourcePages = ['pipelines', 'channels', 'nodes', 'sources', 'mappings', 'consistency_checks', 'scripts'] as const
const pageKeywords: Partial<Record<Page, string>> = {
  fullsync: '历史数据 首次复制 初始化 全库',
  positions: '增量断点 复制位置 GTID',
  transport: '网络连接 中继 Relay',
  nodes: '部署包 Agent 上线',
  logs: '错误 异常 失败 排查',
}

export function QuickFind({ onClose, trigger }: { onClose: () => void; trigger: RefObject<HTMLButtonElement | null> }) {
  const [search, setSearch] = useState('')
  const [selection, setSelection] = useState(0)
  const list = useId()
  const { user, snapshot, navigate } = useConsole()
  const items: { page: Page; label: string; id?: string; score: number }[] = []
  const term = search.trim().toLowerCase()
  const terms = term.split(/\s+/)
  const allowed = (page: Page) => user && accessible(page, user.role, snapshot.roles)
  const score = (label: string, id: string, context: string) => {
    const name = label.toLowerCase()
    const key = id.toLowerCase()
    if (term === name || term === key) return 0
    if (name.startsWith(term) || key.startsWith(term)) return 1
    if (name.includes(term) || key.includes(term)) return 2
    const contains = `${name} ${key} ${context.toLowerCase()}`
    return terms.every((part) => contains.includes(part)) ? 3 : 4
  }
  if (!term) {
    const accessibleShortcuts = shortcuts.filter(allowed)
    const defaults = accessibleShortcuts.length
      ? accessibleShortcuts
      : navigation.flatMap((group) => group.items.map(({ page }) => page)).filter((page) => page !== 'overview' && allowed(page))
    for (const page of defaults) items.push({ page, label: pageTitle(page), score: 0 })
  } else {
    for (const group of navigation) {
      for (const { page } of group.items) {
        if (!allowed(page)) continue
        const label = pageTitle(page)
        const rank = score(label, page, [summaries[page], pageKeywords[page], group.label].filter(Boolean).join(' '))
        if (rank < 4) items.push({ page, label, score: rank })
      }
    }
    for (const page of resourcePages) {
      if (!allowed(page)) continue
      for (const row of snapshot[page]) {
        const rank = score(row.name, row.id, pageTitle(page))
        if (rank < 3 || rank === 3 && terms.length > 1)
          items.push({ page, label: row.name, id: row.id, score: rank })
      }
    }
  }
  const results = items.sort((a, b) => a.score - b.score).slice(0, 30)
  const active = Math.min(selection, results.length - 1)
  function go(item: (typeof items)[number]) {
    navigate(item.page, item.id, item.id ? 'details' : '')
    onClose()
  }
  return (
    <Modal
      title="快速查找"
      description="用名称或 ID 查找页面和资源。"
      className="quick-find"
      onClose={onClose}
      returnFocus={trigger}
    >
      <div className="dialog-body">
        <div className="search-box">
          <Search size={18} />
          <input
            autoFocus
            aria-label="搜索页面或资源"
            role="combobox"
            aria-autocomplete="list"
            aria-controls={list}
            aria-expanded={results.length > 0}
            aria-activedescendant={active >= 0 ? list + active : undefined}
            value={search}
            placeholder="例如 同步管道、GTID 或数据库名称"
            onChange={(event) => { setSearch(event.target.value); setSelection(0) }}
            onKeyDown={(e) => {
              if (e.nativeEvent.isComposing || active < 0) return
              if (e.key === 'Enter') {
                e.preventDefault()
                const item = results[active]
                if (item) go(item)
              }
              if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                e.preventDefault()
                const next = (active + (e.key === 'ArrowDown' ? 1 : -1) + results.length) % results.length
                setSelection(next)
                document.getElementById(list + next)?.scrollIntoView({ block: 'nearest' })
              }
            }}
          />
        </div>
        <div className="quick-results" id={list} role="listbox" aria-label={term ? '搜索结果' : '常用入口'}>
          {results.map((item, index) => (
            <button key={item.page + '/' + (item.id ?? '')} id={list + index} role="option"
              type="button" tabIndex={-1} aria-selected={index === active} onClick={() => go(item)}>
              <span>{item.label}</span>
              <small>{item.id ? pageTitle(item.page) : '页面'}</small>
              <ChevronRight size={14} />
            </button>
          ))}
        </div>
        {!results.length && <p className="quick-note" role="status">{term ? '没有找到匹配的页面或资源。' : '当前账号没有可打开的功能。'}</p>}
        {items.length > results.length && <p className="quick-note">仅显示前 30 项。可以输入更完整的名称。</p>}
      </div>
    </Modal>
  )
}
