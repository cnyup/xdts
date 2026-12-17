import { Component } from 'react'
import type { ReactNode } from 'react'
import { text } from '../i18n'

/** ErrorBoundary 接住渲染期抛出的异常，给出可操作的提示，而不是让整个页面空白。 */
export class ErrorBoundary extends Component<{ children: ReactNode }, { failed: boolean }> {
  state = { failed: false }

  static getDerivedStateFromError() { return { failed: true } }

  render() {
    if (!this.state.failed) return this.props.children
    return <div className="initial-loading" role="alert"><p>{text.renderFailed}</p><button className="button primary" type="button" onClick={() => window.location.reload()}>{text.reloadPage}</button></div>
  }
}
