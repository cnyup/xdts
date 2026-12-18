import { useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { ChevronRight, Database, RefreshCw, Table2 } from 'lucide-react'
import { text } from '../i18n'
import type { DataSource } from '../model'
import { accessible } from '../navigation'
import { activeCommand } from '../operations'
import { useConsole } from '../store'
import { sourceOwnerNode } from '../selectors'
import { Empty, Modal } from './UI'
import '../styles/task-actions.css'

type Location = { schema?: string; table?: string }

function queryAction(location: Location) {
  if (location.table) return 'list-columns'
  return location.schema ? 'list-tables' : 'list-databases'
}

export function MetadataBrowser({ source, onClose }: { source: DataSource; onClose: () => void }) {
  const snapshot = useConsole((state) => state.snapshot)
  const user = useConsole((state) => state.user)
  const command = useConsole((state) => state.command)
  const busy = useConsole((state) => state.busy)
  const currentSource = snapshot.sources.find((item) => item.id === source.id)
  const owner = sourceOwnerNode(snapshot, currentSource)
  const canReadResults = !!user && accessible('commands', user.role, snapshot.roles)
  const [location, setLocation] = useState<Location>({})
  const [namespace, setNamespace] = useState(source.database ?? '')
  const [table, setTable] = useState('')
  const [commandID, setCommandID] = useState('')
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const manual = useRef<HTMLDetailsElement>(null)
  const latest = snapshot.commands.find((item) => item.id === commandID)
  const pending = !!commandID && (!latest || activeCommand(latest))
  const metadata = latest?.metadata

  async function query(next: Location) {
    if (!owner || busy || submitting) return
    setLocation(next)
    setError('')
    setCommandID('')
    setSubmitting(true)
    try {
      const id = await command(owner.id, { ...next, action: queryAction(next), source_id: source.id, pipeline_id: '' }, true)
      if (id) setCommandID(id)
      else setError(useConsole.getState().error)
    } finally {
      setSubmitting(false)
    }
  }

  function manualQuery(event: FormEvent) {
    event.preventDefault()
    const schema = namespace.trim()
    const name = table.trim()
    if (!schema) {
      setError('请输入库名。')
      return
    }
    if (manual.current) manual.current.open = false
    void query({ schema, ...(name ? { table: name } : {}) })
  }

  return (
    <Modal title={`浏览库表 · ${source.name}`} description="从数据库打开表，再查看列和主键。" onClose={onClose} drawer wide>
      <div className="dialog-body task-detail">
        {!owner || !canReadResults ? (
          <p role="alert" className="form-error">{!owner ? text.ownershipMissing : '查看库表需要命令记录的读取权限。'}</p>
        ) : (
          <>
            <nav aria-label="当前库表" className="metadata-path">
              {location.schema ? (
                <>
                  <button type="button" className="text-link" disabled={busy} onClick={() => void query({})}>数据库</button>
                  <ChevronRight size={15} aria-hidden="true" />
                  {location.table ? (
                    <>
                      <button type="button" className="text-link" disabled={busy} onClick={() => void query({ schema: location.schema })}>
                        {location.schema}
                      </button>
                      <ChevronRight size={15} aria-hidden="true" />
                      <strong aria-current="location">{location.table}</strong>
                    </>
                  ) : <strong aria-current="location">{location.schema}</strong>}
                </>
              ) : <strong aria-current="location">数据库</strong>}
            </nav>
            <div aria-live="polite">
              {submitting || pending ? <p className="callout">{text.metadataWaiting}</p>
                : error ? <p role="alert" className="form-error">{error}</p>
                  : latest && !metadata ? <p role="alert" className="form-error">{latest.message || latest.status}</p>
                    : metadata && (
                      <>
                        {!!metadata.schemas?.length && (
                          <ul className="metadata-picker">
                            {metadata.schemas.map((schema) => (
                              <li key={schema}>
                                <button className="button secondary" type="button" disabled={busy} onClick={() => void query({ schema })}>
                                  <Database size={16} aria-hidden="true" /> {schema} <ChevronRight size={15} aria-hidden="true" />
                                </button>
                              </li>
                            ))}
                          </ul>
                        )}
                        {!!metadata.tables?.length && (
                          <ul className="metadata-picker">
                            {metadata.tables.map(({ schema, name }) => (
                              <li key={JSON.stringify([schema, name])}>
                                <button className="button secondary" type="button" disabled={busy} onClick={() => void query({ schema, table: name })}>
                                  <Table2 size={16} aria-hidden="true" /> {name} <ChevronRight size={15} aria-hidden="true" />
                                </button>
                              </li>
                            ))}
                          </ul>
                        )}
                        {!!metadata.columns?.length && (
                          <dl className="entity-details metadata-columns">
                            {metadata.columns.map((column) => (
                              <div key={column.name}>
                                <dt className="mono wrap">{column.name}</dt>
                                <dd className="wrap">{column.data_kind}{column.primary_key ? ' · 主键' : ''}{column.nullable ? ' · 可空' : ''}</dd>
                              </div>
                            ))}
                          </dl>
                        )}
                        {!metadata.schemas?.length && !metadata.tables?.length && !metadata.columns?.length && (
                          <Empty message={location.table ? '没有可见的列' : location.schema ? '没有可见的表' : '没有可见的数据库'}
                            description="结果取决于数据源账号可以访问的范围。" />
                        )}
                      </>
                    )}
            </div>
            {!submitting && !pending && !metadata && (
              <button className="button primary metadata-query" type="button" disabled={busy} onClick={() => void query(location)}>
                {commandID || error ? '重新查询' : '查看数据库'}
              </button>
            )}
            {metadata && <button className="text-link metadata-query" type="button" disabled={busy} onClick={() => void query(location)}>
              <RefreshCw size={14} aria-hidden="true" /> 刷新当前列表
            </button>}
            <details className="config-fold" ref={manual}>
              <summary>直接打开指定库表</summary>
              <form className="form-grid" onSubmit={manualQuery}>
                <div className="form-field"><label htmlFor="metadata-namespace">数据库</label><input id="metadata-namespace" value={namespace} required disabled={busy} onChange={(event) => setNamespace(event.target.value)} /></div>
                <div className="form-field"><label htmlFor="metadata-table">表名（可选）</label><input id="metadata-table" value={table} disabled={busy} onChange={(event) => setTable(event.target.value)} /></div>
                <button className="button secondary metadata-query" type="submit" disabled={busy}>打开</button>
              </form>
            </details>
          </>
        )}
      </div>
      <div className="dialog-footer"><button className="button secondary" type="button" onClick={onClose}>{text.close}</button></div>
    </Modal>
  )
}
