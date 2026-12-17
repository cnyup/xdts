import { ChevronRight, Search } from 'lucide-react'
import { useState } from 'react'
import type { Page } from '../model'
import { accessible, navigation } from '../navigation'
import { useConsole } from '../store'
import { pageTitle } from '../i18n'
import { Modal } from './UI'

export function QuickFind({ onClose }: { onClose: () => void }) {
  const [search, setSearch] = useState('')
  const { user, snapshot, navigate } = useConsole()
  const items: { page: Page; label: string; id?: string }[] = []
  const term = search.trim().toLowerCase()
  for (const group of navigation) {
    for (const { page } of group.items) {
      const label = pageTitle(page)
      if (user && accessible(page, user.role, snapshot.roles) && (label + page).toLowerCase().includes(term))
        items.push({ page, label })
    }
  }
  if (term) {
    for (const page of ['pipelines', 'channels', 'nodes', 'sources', 'mappings'] as const) {
      if (!user || !accessible(page, user.role, snapshot.roles)) continue
      for (const row of snapshot[page]) {
        if ((row.name + ' ' + row.id).toLowerCase().includes(term)) items.push({ page, label: row.name, id: row.id })
      }
    }
  }
  function go(item: (typeof items)[number]) {
    navigate(item.page, item.id)
    onClose()
  }
  return (
    <Modal
      title="快速查找"
      description="搜索页面、管道、通道、节点、数据源或库表映射"
      className="quick-find"
      onClose={onClose}
    >
      <div className="dialog-body">
        <div className="search-box">
          <Search size={18} />
          <input
            autoFocus
            aria-label="搜索页面或资源"
            value={search}
            placeholder="输入名称或 ID，回车打开第一项"
            onChange={(e) => setSearch(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter' && !e.nativeEvent.isComposing && items[0]) go(items[0])
            }}
          />
        </div>
        <div className="quick-results">
          {!items.length && <p role="status">没有找到匹配的页面或资源</p>}
          {items.slice(0, 50).map((item) => (
            <button key={item.page + '/' + (item.id ?? '')} onClick={() => go(item)}>
              <span>{item.label}</span>
              <small>{item.id ? pageTitle(item.page) : '页面'}</small>
              <ChevronRight size={14} />
            </button>
          ))}
          {items.length > 50 && <p>仅显示前 50 项，请输入更完整的名称。</p>}
        </div>
      </div>
    </Modal>
  )
}
