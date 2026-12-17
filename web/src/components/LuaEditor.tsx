import { useEffect, useRef } from 'react'
import { defaultKeymap, history, historyKeymap, indentWithTab } from '@codemirror/commands'
import { indentOnInput, indentUnit, StreamLanguage, syntaxHighlighting, defaultHighlightStyle, bracketMatching } from '@codemirror/language'
import { Compartment, EditorState } from '@codemirror/state'
import { drawSelection, EditorView, highlightActiveLine, highlightActiveLineGutter, keymap, lineNumbers } from '@codemirror/view'
import { lua } from '@codemirror/legacy-modes/mode/lua'

const editorTheme = EditorView.theme({
  '&': { backgroundColor: 'var(--surface-subtle)', color: 'var(--text)', fontSize: '12px' },
  '.cm-content': { minHeight: '260px', padding: '12px 0' },
  '.cm-scroller': { fontFamily: '"SFMono-Regular", Consolas, monospace', lineHeight: '1.65', overflow: 'auto' },
  '.cm-gutters': { backgroundColor: 'var(--surface-muted)', color: 'var(--subtle)', border: 'none', paddingRight: '6px' },
  '.cm-activeLineGutter': { backgroundColor: 'var(--accent-soft)', color: 'var(--accent)' },
  '.cm-activeLine': { backgroundColor: 'var(--surface-muted)' },
  '.cm-selectionBackground, ::selection': { backgroundColor: 'var(--selection) !important' },
  '&.cm-focused': { outline: 'none' },
})

// access 是编辑器能否编辑的那一组设置；它放在 Compartment 里，readOnly 变化时无需重建编辑器即可替换。
const access = new Compartment()
const accessOf = (readOnly: boolean) => [EditorState.readOnly.of(readOnly), EditorView.editable.of(!readOnly)]

/** LuaEditor provides a line-numbered, syntax-highlighted Lua editor. */
export function LuaEditor({ id, value, readOnly = false, onChange, ariaLabel, ariaDescribedBy }: {
  id?: string
  value: string
  readOnly?: boolean
  onChange?: (value: string) => void
  ariaLabel?: string
  ariaDescribedBy?: string
}) {
  const host = useRef<HTMLDivElement>(null)
  const view = useRef<EditorView | null>(null)
  const changeRef = useRef(onChange)
  useEffect(() => { changeRef.current = onChange }, [onChange])

  useEffect(() => {
    if (!host.current) return
    const state = EditorState.create({
      doc: value,
      extensions: [
        lineNumbers(), highlightActiveLineGutter(), highlightActiveLine(), drawSelection(), bracketMatching(), indentOnInput(),
        indentUnit.of('  '), StreamLanguage.define(lua), syntaxHighlighting(defaultHighlightStyle), history(),
        keymap.of([...defaultKeymap, ...historyKeymap, indentWithTab]), editorTheme,
        access.of(accessOf(readOnly)),
        EditorView.updateListener.of(update => {
          if (update.docChanged) changeRef.current?.(update.state.doc.toString())
        }),
      ],
    })
    const editor = new EditorView({ state, parent: host.current })
    view.current = editor
    return () => { editor.destroy(); view.current = null }
    // 每个表单或详情视图只创建一次编辑器实例。
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  // 保存期间整张表单被禁用，readOnly 随之变化；挂载时设定一次不够。
  useEffect(() => { view.current?.dispatch({ effects: access.reconfigure(accessOf(readOnly)) }) }, [readOnly])

  useEffect(() => {
    const editor = view.current
    if (!editor || editor.state.doc.toString() === value) return
    editor.dispatch({ changes: { from: 0, to: editor.state.doc.length, insert: value } })
  }, [value])

  return <div id={id} className={`lua-editor ${readOnly ? 'lua-editor-readonly' : ''}`} ref={host} role="textbox" aria-label={ariaLabel} aria-describedby={ariaDescribedBy} aria-readonly={readOnly} />
}
