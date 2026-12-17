import { useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { text } from '../i18n'
import type { CommandAction, DataSource } from '../model'
import { useConsole } from '../store'
import { sourceOwnerNode } from '../selectors'
import { Modal } from './UI'

export function MetadataBrowser({ source, onClose }: { source: DataSource; onClose: () => void }) {
  const snapshot = useConsole(state => state.snapshot)
  const command = useConsole(state => state.command)
  const busy = useConsole(state => state.busy)
  const currentSource = snapshot.sources.find(item => item.id === source.id)
  const owner = sourceOwnerNode(snapshot, currentSource)
  const node = currentSource?.node_id ?? ''
  const [action, setAction] = useState<CommandAction>('list-databases')
  const [namespace, setNamespace] = useState(source.database ?? ''), [table, setTable] = useState('')
  const [commandID, setCommandID] = useState('')
  const [error, setError] = useState('')
  const sequence = useRef(0)
  const latest = commandID && snapshot.commands.find(item => item.id === commandID && item.node_id === node && item.source_id === source.id && item.action === action)
  function reset() {
    sequence.current++
    setCommandID('')
    setError('')
  }
  async function submit(event: FormEvent) {
    event.preventDefault()
    if (!owner || busy) return
    reset()
    const current = sequence.current
    const id = await command(node, { action, source_id: source.id, pipeline_id: '', ...(action !== 'list-databases' ? { schema: namespace } : {}), ...(action === 'list-columns' ? { table } : {}) })
    if (sequence.current !== current) return
    if (id) setCommandID(id)
    else setError(useConsole.getState().error)
  }
  return <Modal title={`${text.metadata} · ${source.name}`} description={text.commandHint} onClose={onClose} drawer wide>
    <form onSubmit={event => void submit(event)}>
      <div className="dialog-body form-grid">
        <div className="form-field"><label htmlFor="metadata-node">{text.ownerNode}</label><select id="metadata-node" value={node} disabled required><option value={node}>{owner?.name ?? '—'}</option></select><small>{text.sourceExecutionNode}</small></div>
        <div className="form-field"><label htmlFor="metadata-action">{text.commandAction}</label>
          <select id="metadata-action" value={action} onChange={event => { reset(); setAction(event.target.value as CommandAction) }}>
            <option value="list-databases">{text.databases}</option><option value="list-tables">{text.tables}</option><option value="list-columns">{text.columnList}</option>
          </select>
        </div>
        {!owner && <p role="alert" className="form-error full-width">{text.ownershipMissing}</p>}
        {action !== 'list-databases' && <div className="form-field"><label htmlFor="metadata-namespace">{text.namespace}</label><input id="metadata-namespace" value={namespace} required onChange={event => { reset(); setNamespace(event.target.value); setTable('') }} /></div>}
        {action === 'list-columns' && <div className="form-field"><label htmlFor="metadata-table">{text.tableName}</label><input id="metadata-table" value={table} required onChange={event => { reset(); setTable(event.target.value) }} /></div>}
        {error && <p role="alert" className="form-error full-width">{error}</p>}
        {commandID && <div className="full-width" aria-live="polite">
          <h3>{text.metadataResult}</h3>
          {!latest || ['PENDING', 'SENT', 'RUNNING'].includes(latest.status) ? <p className="callout">{text.metadataWaiting}</p>
            : !latest.metadata ? <p className="form-error">{latest.message || latest.status}</p>
              : <>
                <div className="node-tags">{latest.metadata.schemas?.map(database => <button className="button secondary small" type="button" key={database} onClick={() => { reset(); setNamespace(database); setTable(''); setAction('list-tables') }}>{database}</button>)}</div>
                <div className="node-tags">{latest.metadata.tables?.map(item => <button className="button secondary small" type="button" key={`${item.schema}.${item.name}`} onClick={() => { reset(); setNamespace(item.schema); setTable(item.name); setAction('list-columns') }}>{item.schema}.{item.name}</button>)}</div>
                {latest.metadata.columns?.map(column => <p key={column.name} className="mono">{column.name} · {column.data_kind}{column.nullable ? ` · ${text.nullable}` : ''}{column.primary_key ? ` · ${text.primaryKey}` : ''}</p>)}
                {!latest.metadata.columns?.length && !latest.metadata.tables?.length && !latest.metadata.schemas?.length && <p>{text.empty}</p>}
              </>}
        </div>}
      </div>
      <div className="dialog-footer"><button className="button secondary" type="button" onClick={onClose}>{text.close}</button><button className="button primary" type="submit" disabled={busy || !owner}>{text.query}</button></div>
    </form>
  </Modal>
}
