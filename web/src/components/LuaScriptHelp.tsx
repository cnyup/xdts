import { useId, useState } from 'react'
import { BookOpen, Check, ChevronDown, Copy, FileCode2, Plus } from 'lucide-react'
import { luaScriptExamples, luaScriptHelp as help } from '../lua-script-help'
import { SearchField } from './Filters'
import '../styles/lua-help.css'

type Example = (typeof luaScriptExamples)[number]
type Group = { title: string; rows: ReadonlyArray<readonly [string, string]>; note?: string }

const groups: Group[] = [
  { title: '入口与返回值', rows: help.hooks, note: help.introduction },
  { title: help.methodsTitle, rows: help.methods, note: help.keyRestriction },
  { title: help.typesTitle, rows: help.types },
  { title: help.decimalTitle, rows: help.decimal, note: help.decimalIntroduction },
  { title: help.configurationTitle, rows: help.configuration },
  { title: '沙箱与限制', rows: help.limits },
]

function ExamplePanel({
  example,
  editor,
  onUse,
}: {
  example: Example
  editor: boolean
  onUse?: (example: Example) => void
}) {
  const [copy, setCopy] = useState<'idle' | 'done' | 'failed'>('idle')
  const [confirm, setConfirm] = useState(false)
  async function copyCode() {
    try {
      await navigator.clipboard.writeText(example.code)
      setCopy('done')
    } catch {
      setCopy('failed')
    }
  }
  return (
    <article className="lua-example">
      <h3>{example.title}</h3>
      <p>{example.description}</p>
      <div className="lua-source">
        <div>
          <span>
            <FileCode2 size={15} />
            Lua
          </span>
          <button type="button" onClick={() => void copyCode()}>
            {copy === 'done' ? <Check size={14} /> : <Copy size={14} />}
            <span aria-live="polite">{copy === 'done' ? '已复制' : '复制代码'}</span>
          </button>
        </div>
        <pre className="mono" tabIndex={0}>
          <code>{example.code}</code>
        </pre>
      </div>
      {copy === 'failed' && <p role="status">浏览器未允许复制，请选中代码手动复制。</p>}
      {onUse && (
        <div className="lua-actions">
          {confirm ? (
            <>
              <span role="status">替换编辑器中的全部代码？保存后才会生效。</span>
              <button type="button" className="button secondary small" onClick={() => setConfirm(false)}>
                取消
              </button>
              <button
                type="button"
                className="button primary small"
                onClick={() => {
                  setConfirm(false)
                  onUse(example)
                }}
              >
                确认替换
              </button>
            </>
          ) : (
            <button
              type="button"
              className="button primary small"
              onClick={() => (editor ? setConfirm(true) : onUse(example))}
            >
              <Plus size={14} />
              {editor ? '使用此示例' : '用此示例新建脚本'}
            </button>
          )}
        </div>
      )}
    </article>
  )
}

export function LuaScriptHelp({ editor = false, onUse }: { editor?: boolean; onUse?: (example: Example) => void }) {
  const [open, setOpen] = useState(!editor)
  const [section, setSection] = useState(editor ? 0 : -1)
  const [index, setIndex] = useState(0)
  const [search, setSearch] = useState('')
  const id = useId()
  const term = search.trim().toLowerCase()
  const results = term
    ? groups
        .map((group) => ({
          ...group,
          rows: group.rows.filter((row) => [group.title, ...row].some((part) => part.toLowerCase().includes(term))),
        }))
        .filter((group) => group.rows.length)
    : groups.slice(section, section + 1)
  function select(next: number) {
    setSearch('')
    setSection(next)
  }
  const example = luaScriptExamples[index]!
  return (
    <section className={'lua-help' + (editor ? ' lua-inline' : ' panel')} aria-label={help.title}>
      <button
        type="button"
        className="lua-heading"
        aria-expanded={open}
        aria-controls={id}
        onClick={() => setOpen(!open)}
      >
        <BookOpen size={18} />
        <strong>{help.title}</strong>
        <span>示例与 API 速查</span>
        <ChevronDown size={16} />
      </button>
      <div id={id} hidden={!open}>
        <div className="lua-layout">
          <div className="lua-index">
            <SearchField label="搜索 Lua 参数和方法" placeholder="查找参数或方法" value={search} onChange={setSearch} />
            <nav aria-label="Lua 说明目录">
              {['脚本示例', ...groups.map((group) => group.title)].map((title, i) => (
                <button
                  type="button"
                  key={title}
                  aria-pressed={!term && section === i - 1}
                  onClick={() => select(i - 1)}
                >
                  {title}
                </button>
              ))}
            </nav>
          </div>
          <div className="lua-content">
            {section === -1 && !term ? (
              <>
                <div className="lua-choices" role="group" aria-label="选择示例">
                  {luaScriptExamples.map((item, i) => (
                    <button key={item.title} type="button" aria-pressed={index === i} onClick={() => setIndex(i)}>
                      {item.label}
                    </button>
                  ))}
                </div>
                <ExamplePanel key={index} example={example} editor={editor} onUse={onUse} />
              </>
            ) : (
              <>
                {term && (
                  <p role="status">
                    {results.length
                      ? '找到 ' + results.reduce((n, g) => n + g.rows.length, 0) + ' 条说明'
                      : '未找到匹配项，试试 row:set 或 timeout_ms。'}
                  </p>
                )}
                {results.map((group) => (
                  <section key={group.title} className="lua-reference">
                    <h3>{group.title}</h3>
                    {group.note && !term && <p>{group.note}</p>}
                    <dl>
                      {group.rows.map(([name, description]) => (
                        <div key={name}>
                          <dt>
                            <code>{name}</code>
                          </dt>
                          <dd>{description}</dd>
                        </div>
                      ))}
                    </dl>
                  </section>
                ))}
              </>
            )}
          </div>
        </div>
      </div>
    </section>
  )
}
