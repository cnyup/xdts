import { useRef } from 'react'
import type { ReactNode } from 'react'
import * as Dialog from '@radix-ui/react-dialog'
import { Ellipsis } from 'lucide-react'

export function ActionMenu({ label, children }: { label: string; children: ReactNode }) {
  const trigger = useRef<HTMLButtonElement>(null)
  return (
    <Dialog.Root>
      <Dialog.Trigger asChild>
        <button className="icon-button menu-button" title="更多操作" aria-label={'更多操作 · ' + label} ref={trigger}>
          <Ellipsis size={18} />
        </button>
      </Dialog.Trigger>
      <Dialog.Portal>
        <Dialog.Overlay className="action-overlay" />
        <Dialog.Content
          className="action-menu"
          aria-describedby={undefined}
          onOpenAutoFocus={(event) => {
            const rect = trigger.current?.getBoundingClientRect()
            const surface = event.currentTarget as HTMLElement
            if (!rect || !surface) return
            const x = Math.max(10, Math.min(window.innerWidth - surface.offsetWidth - 10, rect.right - surface.offsetWidth))
            const y =
              rect.bottom + 6 + surface.offsetHeight < window.innerHeight - 10
                ? rect.bottom + 6
                : rect.top - surface.offsetHeight - 6
            surface.style.left = x + 'px'
            surface.style.top = Math.max(10, y) + 'px'
          }}
        >
          <Dialog.Title>{label}</Dialog.Title>
          {children}
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}

export function MenuAction({
  children,
  onClick,
  disabled,
  danger,
  title,
}: {
  children: ReactNode
  onClick: () => void
  disabled?: boolean
  danger?: boolean
  title?: string
}) {
  return (
    <Dialog.Close asChild>
      <button className={danger ? 'danger' : ''} disabled={disabled} onClick={onClick} title={title}>
        {children}
      </button>
    </Dialog.Close>
  )
}
