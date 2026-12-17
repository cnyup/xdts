import type { ReactNode } from 'react'
import type { Page } from '../model'
import { pageTitle } from '../i18n'
import { summaries } from '../navigation'

export function PageHeading({ page, children }: { page: Page; children?: ReactNode }) {
  return (
    <div className="page-head">
      <div>
        <h1>{pageTitle(page)}</h1>
        <p>{summaries[page]}</p>
      </div>
      {children && <div className="page-actions">{children}</div>}
    </div>
  )
}
