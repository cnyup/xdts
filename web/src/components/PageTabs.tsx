import { useId } from 'react'
import type { ReactNode } from 'react'
import { useConsole } from '../store'
import type { Page } from '../model'

// 切换视图时保留父组件，避免丢失列表筛选条件。
export function PageTabs({
  page,
  label,
  tabs,
  value,
  hint,
  standalone,
  children,
}: {
  page: Page
  label: string
  tabs: [string, string][]
  value: string
  hint?: string
  standalone?: boolean
  children: ReactNode
}) {
  const id = useId()
  const { navigate, filter } = useConsole()
  function select(key: string) {
    if (value !== key) navigate(page, filter, key)
  }
  return (
    <>
      <div className={standalone ? 'status-tabs page-tabs' : 'status-tabs'}>
        <div role="tablist" aria-label={label}>
          {tabs.map(([key, title], index) => (
            <button
              key={key}
              type="button"
              id={id + key}
              role="tab"
              tabIndex={key === value ? 0 : -1}
              aria-selected={value === key}
              aria-controls={id + 'panel'}
              onClick={() => select(key)}
              onKeyDown={(event) => {
                const next = { ArrowLeft: index - 1, ArrowRight: index + 1, Home: 0, End: tabs.length - 1 }[event.key]
                if (next === undefined) return
                event.preventDefault()
                const target = tabs[(next + tabs.length) % tabs.length]![0]
                select(target)
                document.getElementById(id + target)?.focus()
              }}
            >
              {title}
            </button>
          ))}
        </div>
        {hint && <span>{hint}</span>}
      </div>
      <div role="tabpanel" id={id + 'panel'} aria-labelledby={id + value}>
        {children}
      </div>
    </>
  )
}
