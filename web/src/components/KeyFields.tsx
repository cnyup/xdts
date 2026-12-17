import { RefreshCw } from 'lucide-react'
import { text } from '../i18n'
import type { useKeyMetadata } from '../inspection'

export function KeyFields({
  meta,
  lines,
  onLines,
  busy,
}: {
  meta: ReturnType<typeof useKeyMetadata>
  lines: string
  onLines: (value: string) => void
  busy: boolean
}) {
  const { schema, table, columns, target } = meta
  function choose(schema: string, table = '') {
    onLines('')
    meta.select({ schema, table })
  }
  return (
    <>
      <div className="full-width lookup-heading">
        <strong>源表与键列</strong>
        <button
          type="button"
          className="text-link small"
          disabled={busy || !!meta.loading}
          onClick={() => {
            onLines('')
            meta.reload()
          }}
        >
          <RefreshCw size={14} />
          刷新库表
        </button>
      </div>
      <div className="form-field">
        <label htmlFor="key-schema">源库</label>
        <select
          id="key-schema"
          required
          value={schema}
          disabled={busy || !meta.schemas.length}
          onChange={(e) => choose(e.target.value)}
        >
          <option value="">请选择源库</option>
          {meta.schemas.map((value) => (
            <option key={value}>{value}</option>
          ))}
        </select>
      </div>
      <div className="form-field">
        <label htmlFor="key-table">源表</label>
        <select
          id="key-table"
          required
          value={table}
          disabled={busy || !meta.names.length}
          onChange={(e) => choose(schema, e.target.value)}
        >
          <option value="">请选择源表</option>
          {meta.names.map((value) => (
            <option key={value}>{value}</option>
          ))}
        </select>
      </div>
      {meta.loading && (
        <p className="muted full-width" role="status">
          {meta.loading}
        </p>
      )}
      {meta.error && (
        <p className="form-error full-width" role="alert">
          {meta.error}
        </p>
      )}
      {target && columns.length > 0 && (
        <>
          <div className="full-width key-plan">
            <div>
              目标表{' '}
              <strong className="mono">
                {target.schema}.{target.name}
              </strong>
            </div>
            <div>
              {text.keyColumns}{' '}
              {columns.map((column, i) => (
                <span key={column.name} className="mono">
                  {i + 1}. {column.name} <small>{column.data_kind}</small>
                </span>
              ))}
            </div>
          </div>
          <div className="form-field full-width">
            <label htmlFor="command-keys">{text.keyValues}</label>
            <textarea
              id="command-keys"
              required
              rows={5}
              spellCheck={false}
              className="mono"
              disabled={busy}
              value={lines}
              onChange={(e) => onLines(e.target.value)}
              placeholder={'每行填写 ' + columns.map((c) => c.name).join(', ')}
            />
            <small>{columns.length === 1 ? '每行一个键值，最多 1000 行。' : text.keyValuesHint}</small>
          </div>
        </>
      )}
    </>
  )
}
