import * as Dialog from '@radix-ui/react-dialog'
import { ChevronLeft, ChevronRight, X, Inbox } from 'lucide-react'
import { useEffect, useRef, useState } from 'react'
import type { PropsWithChildren, ReactNode, RefObject } from 'react'
import { text } from '../i18n'

export function Badge({ value = 'WAITING' }: { value: string }) {
  const tone = [
    'ENABLED',
    'MATCH',
    'DIRECT',
    'START',
    'ONLINE',
    'RUNNING',
    'FULL_SYNC',
    'SUCCESS',
    'SUCCEEDED',
    'COMPLETED',
    'ACKED',
    'APPLIED',
    'RECOVERED',
  ].includes(value.toUpperCase())
    ? 'success'
    : ['DIFFERENT', 'FATAL', 'ERROR', 'FAILED', 'OFFLINE', 'ALARMING', 'BLOCKED'].includes(value.toUpperCase())
      ? 'danger'
      : ['PAUSED', 'REPAIRING', 'INCOMPLETE', 'PAUSE', 'PENDING', 'SENT', 'WARN', 'APPLYING', 'DRAINING'].includes(value.toUpperCase())
        ? 'warning'
        : 'neutral'
  return (
    <span className={`badge badge-${tone}`}>
      <span className="status-dot" />
      {text.states[value.toUpperCase()] ?? value ?? text.pending}
    </span>
  )
}

// persistent 用于带表单的弹窗：点击遮罩不关闭，避免误触丢失未保存输入；Esc 与关闭按钮仍可关闭。
export function Modal({
  title,
  description,
  children,
  onClose,
  wide = false,
  drawer = false,
  className = '',
  persistent = false,
  dirty = false,
  busy = false,
  returnFocus,
}: PropsWithChildren<{
  title: string
  description?: string
  onClose: () => void
  wide?: boolean
  drawer?: boolean
  className?: string
  persistent?: boolean
  dirty?: boolean
  busy?: boolean
  returnFocus?: RefObject<HTMLElement | null>
}>) {
  const [discard, setDiscard] = useState(false)
  const content = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (!globalThis.CSS?.supports?.('selector(select:open)')) return
    // 第一次按 Esc 仅关闭原生选择器，避免外层 Radix 表单也被关闭。
    const escapePicker = (event: KeyboardEvent) => {
      if (event.key === 'Escape' && content.current?.querySelector('select:open')) event.stopPropagation()
    }
    window.addEventListener('keydown', escapePicker, true)
    return () => window.removeEventListener('keydown', escapePicker, true)
  }, [])
  return (
    <Dialog.Root
      open
      onOpenChange={(open) => {
        if (open || busy) return
        if (dirty) setDiscard(true)
        else onClose()
      }}
    >
      <Dialog.Portal>
        <Dialog.Overlay className={drawer ? 'dialog-overlay drawer-overlay' : 'dialog-overlay'} />
        <Dialog.Content
          ref={content}
          className={`dialog-content ${drawer ? 'dialog-drawer' : ''} ${wide ? 'dialog-wide' : ''} ${className}`}
          onInteractOutside={persistent ? (event) => event.preventDefault() : undefined}
          onCloseAutoFocus={returnFocus && ((event) => {
            event.preventDefault()
            returnFocus.current?.focus({ preventScroll: true })
          })}
        >
          <div className="dialog-heading">
            <div>
              <Dialog.Title>{title}</Dialog.Title>
              <Dialog.Description>{description ?? text.appSubtitle}</Dialog.Description>
            </div>
            <Dialog.Close disabled={busy} className="icon-button" aria-label={text.close}>
              <X size={20} />
            </Dialog.Close>
          </div>
          {children}
          {discard && (
            <Modal title="放弃未保存的修改？" description={title} persistent onClose={() => setDiscard(false)}>
              <div className="dialog-body">关闭后将丢失本次修改，已保存的配置保持不变。</div>
              <div className="dialog-footer">
                <button autoFocus type="button" className="button secondary" onClick={() => setDiscard(false)}>
                  继续编辑
                </button>
                <button type="button" className="button destructive" disabled={busy} onClick={onClose}>
                  放弃修改
                </button>
              </div>
            </Modal>
          )}
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}

export function TableValue({
  title,
  description,
  value,
  preview,
}: {
  title: string
  description: string
  value: string
  preview?: string
}) {
  const [selected, setSelected] = useState('')
  const trigger = useRef<HTMLButtonElement>(null)
  return (
    <>
      <button
        ref={trigger}
        type="button"
        className="text-link small"
        aria-haspopup="dialog"
        aria-label={preview ? `查看 ${title} ${preview}` : undefined}
        onClick={() => setSelected(value)}
      >
        {preview ?? `查看 ${title}`}
      </button>
      {selected && (
        <Modal title={title} description={description} onClose={() => setSelected('')} returnFocus={trigger}>
          <div className="dialog-body" tabIndex={0}>
            <pre className="table-value mono wrap">{selected}</pre>
          </div>
        </Modal>
      )}
    </>
  )
}

export function CancelEdit({ busy }: { busy: boolean }) {
  return (
    <Dialog.Close type="button" disabled={busy} className="button secondary">
      {text.cancel}
    </Dialog.Close>
  )
}

export function Empty({
  message = text.empty,
  description = text.emptyDescription,
}: {
  message?: string
  description?: string
}) {
  return (
    <div className="empty-state">
      <span className="empty-icon">
        <Inbox size={25} />
      </span>
      <strong>{message}</strong>
      <p>{description}</p>
    </div>
  )
}

export interface TableColumn<T> {
  title: string
  render: (item: T) => ReactNode
}
export function DataTable<T>({
  columns,
  rows,
  rowKey,
  empty = text.empty,
}: {
  columns: TableColumn<T>[]
  rows: T[]
  rowKey: (row: T, index: number) => string
  empty?: string
}) {
  if (rows.length === 0)
    return <Empty message={empty} description={empty === text.noMatches ? '请修改查询条件或清除筛选。' : undefined} />
  return (
    <div className="table-scroll data-table">
      <table>
        <thead>
          <tr>
            {columns.map((column, index) => (
              <th key={index} scope="col">
                {column.title}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, rowIndex) => (
            <tr key={rowKey(row, rowIndex)}>
              {columns.map((column, index) => (
                <td key={index} data-label={column.title}>
                  {column.render(row)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

const pageSizes = [5, 10, 20, 50, 100] as const

// Pagination 渲染统一的分页脚注：记录数、每页条数选择与翻页按钮。
export function Pagination({
  total,
  page,
  pageSize,
  onPage,
  onPageSize,
}: {
  total: number
  page: number
  pageSize: number
  onPage: (page: number) => void
  onPageSize: (size: number) => void
}) {
  const maxPage = Math.max(0, Math.ceil(total / pageSize) - 1)
  return (
    <div className="table-footer">
      <span>
        {total} {text.recordCount}
      </span>
      <div className="pagination">
        <label className="page-size">
          <span>{text.perPage}</span>
          <select
            aria-label={text.perPage}
            value={pageSize}
            onChange={(event) => onPageSize(Number(event.target.value))}
          >
            {pageSizes.map((size) => (
              <option key={size} value={size}>
                {size}
              </option>
            ))}
          </select>
        </label>
        <button
          className="icon-button"
          disabled={page === 0}
          aria-label={text.previous}
          onClick={() => onPage(page - 1)}
        >
          <ChevronLeft size={17} />
        </button>
        <span>
          {page + 1} / {maxPage + 1}
        </span>
        <button
          className="icon-button"
          disabled={page >= maxPage}
          aria-label={text.next}
          onClick={() => onPage(page + 1)}
        >
          <ChevronRight size={17} />
        </button>
      </div>
    </div>
  )
}
