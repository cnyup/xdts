import { Component, lazy, Suspense } from 'react'
import type { ComponentProps } from 'react'
import { text } from '../i18n'
import type { LuaEditor } from './LuaEditor'

type Props = ComponentProps<typeof LuaEditor>
const loadEditor = () => lazy(async () => ({ default: (await import('./LuaEditor')).LuaEditor }))
const initialEditor = loadEditor()

// 加载失败时保留由表单持有的脚本内容。重试需要新的 lazy 实例，旧实例会缓存失败。
export class LazyLuaEditor extends Component<Props> {
  state = { Editor: initialEditor, failed: false }

  static getDerivedStateFromError() { return { failed: true } }

  render() {
    const { Editor, failed } = this.state
    const { id, ariaLabel, ariaDescribedBy, value, readOnly, onChange } = this.props
    if (failed) return <>
      <div role="alert" className="callout">{text.editorFailed} <button type="button" className="text-link" onClick={() => this.setState({ Editor: loadEditor(), failed: false })}>{text.retry}</button></div>
      <textarea className="mono" id={id} aria-label={ariaLabel} aria-describedby={ariaDescribedBy} value={value} readOnly={readOnly} onChange={event => onChange?.(event.target.value)} rows={12} spellCheck={false} />
    </>
    return <Suspense fallback={<p role="status" className="callout">{text.editorLoading}</p>}><Editor {...this.props} /></Suspense>
  }
}
