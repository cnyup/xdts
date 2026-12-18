import { useState } from 'react'
import type { ConsistencyCounts, ConsistencyProblem, ConsistencyResult, ConsistencyState } from '../consistency'
import { formatDate, formatNumber } from '../format'
import { text } from '../i18n'
import { canWrite } from '../model'
import { referenceLabel } from '../schema'
import { useConsole } from '../store'
import { PagedTable } from './Telemetry'
import { Badge, Empty, Modal, TableValue } from './UI'
import type { TableColumn } from './UI'
import '../styles/task-actions.css'

function counts(values?: ConsistencyCounts) {
  if (!values) return '—'
  return Object.entries(values).filter(([, n]) => n > 0).map(([key, n]) => {
    const label = key === 'matched' ? '一致' : key === 'pending' ? '待复查' : text.states[key.toUpperCase()] ?? key
    return `${label} ${formatNumber(n)}`
  }).join(' · ') || '—'
}

export function CheckStatus({ state }: { state?: ConsistencyState }) {
  if (!state) return <span className="muted">尚未检查</span>
  const { cycle } = state
  return <div className="check-status">
    {cycle ? <><Badge value="RUNNING" /> {text.checkActions[cycle.kind]} · {text.checkActions[cycle.stage] ?? cycle.stage}</>
      : <Badge value={state.status || 'PENDING'} />}
    {state.last_cycle_at && <small className="muted">{formatDate(state.last_cycle_at)} · {counts(state.counts)}</small>}
    {state.message && <p className="wrap">{state.message}</p>}
    {state.truncated && <p>问题表过多，仅显示部分结果。</p>}
  </div>
}

interface ProblemRow { state: ConsistencyState; problem: ConsistencyProblem }
const tableName = (problem: ConsistencyProblem) => `${problem.schema}.${problem.table}`

function RepairDialog({ row, onClose }: { row: ProblemRow; onClose: () => void }) {
  const snapshot = useConsole(store => store.snapshot)
  const repair = useConsole(store => store.repairCheck)
  const busy = useConsole(store => store.busy)
  const [deleteExtra, setDeleteExtra] = useState(false)
  const [error, setError] = useState('')
  const { state, problem } = row
  const check = snapshot.consistency_checks.find(check => check.id === state.id)
  const current = snapshot.consistency_states.find(item => item.id === state.id)
  const table = tableName(problem)
  const latest = current?.problems?.find(item => tableName(item) === table)
  const changed = !check || current?.cycle || current?.last_cycle_at !== state.last_cycle_at
    || !latest?.repairable || latest.status !== 'DIFFERENT' || latest.fingerprint !== problem.fingerprint
  const onlyExtra = !!problem.target_only && !problem.source_only && !problem.changed
  const disabled = busy || !!changed || (onlyExtra && !deleteExtra)
  async function confirm() {
    if (disabled) return
    // 修复接口会把空表列表解释为所有表，始终只提交本次确认的这一张表。
    if (await repair(state.id, [table], deleteExtra)) onClose()
    else setError(useConsole.getState().error)
  }
  return <Modal title="确认修复目标表" description="管理端先复核差异，再按主键写入目标库。请确认管道、目标表和删除范围。" onClose={onClose} persistent>
    <div className="dialog-body">
      <dl className="entity-details">
        <div><dt>{text.pipeline}</dt><dd>{referenceLabel(snapshot, 'pipelines', state.pipeline_id)}</dd></div>
        <div><dt>{text.consistency_checks}</dt><dd>{check?.name}</dd></div>
        <div><dt>目标表</dt><dd className="mono">{table}</dd></div>
        <div><dt>{text.repairLimit}</dt><dd>{formatNumber(check?.repair_limit || 1000)}</dd></div>
      </dl>
      <p className="callout">UPSERT 管道会补写缺失的行，并以源端数据覆盖内容不同的行。默认保留仅目标端存在的行。</p>
      {!!problem.target_only && <label className="toggle-row"><input type="checkbox" checked={deleteExtra} onChange={event => setDeleteExtra(event.target.checked)} /><span>允许删除仅目标端存在的行（上次发现 {formatNumber(problem.target_only)} 行）</span></label>}
      {deleteExtra && <p className="form-error">复核时仍只存在于目标表的行可能被删除，包含其他应用写入的数据。此操作无法撤销。</p>}
      {(changed || error) && <p role="alert" className="form-error">{changed ? '检查结果已变化或有任务正在执行。请关闭后重新核对。' : error}</p>}
    </div>
    <div className="dialog-footer">
      <button className="button secondary" autoFocus disabled={busy} onClick={onClose}>{text.cancel}</button>
      <button className="button destructive" disabled={disabled} onClick={() => void confirm()}>{deleteExtra ? '确认修复并删除多余行' : '确认修复'}</button>
    </div>
  </Modal>
}

function problemSamples(problem: ConsistencyProblem) {
  const groups = [
    ['仅源端', problem.source_only_keys],
    ['仅目标端', problem.target_only_keys],
    ['内容不同', problem.changed_keys],
  ] as const
  return groups.flatMap(([label, keys]) => keys?.length
    ? [label + '\n' + keys.map(key => JSON.stringify(key.values)).join('\n')]
    : []).join('\n\n')
}

export function ConsistencyResults({ ids, resetKey }: { ids: Set<string>; resetKey: string }) {
  const snapshot = useConsole(store => store.snapshot)
  const writable = useConsole(store => canWrite(store.user,'consistency_checks',store.snapshot.roles))
  const busy = useConsole(store => store.busy)
  const filter = useConsole(store => store.filter)
  const navigate = useConsole(store => store.navigate)
  const [repairing, setRepairing] = useState<ProblemRow>()
  const states = snapshot.consistency_states.filter(state => ids.has(state.id))
  const canRepair = ({ state, problem }: ProblemRow) => problem.status === 'DIFFERENT' && problem.repairable === true && !state.cycle
  const problems = states.flatMap(state => (state.problems ?? []).map(problem => ({ state, problem })))
    .sort((a, b) => Number(canRepair(b)) - Number(canRepair(a)))
  const repairable = problems.filter(canRepair).length
  const results = snapshot.consistency_results.filter(result => ids.has(result.check_id))
  const label = (id: string) => referenceLabel(snapshot, 'consistency_checks', id)
  const problemColumns: TableColumn<ProblemRow>[] = [
    { title: '目标表', render: ({ state, problem }) => <div className="entity-name">
      <strong className="mono wrap">{tableName(problem)}</strong>
      <span>{label(state.id)}</span>
    </div> },
    { title: text.status, render: ({ problem }) => <Badge value={problem.status} /> },
    { title: '差异行', render: ({ problem }) => {
      const samples = problemSamples(problem)
      const amounts: [string, number | undefined][] = [['仅源端', problem.source_only], ['仅目标端', problem.target_only], ['内容不同', problem.changed]]
      const summary = amounts.filter(([, count]) => !!count)
      return <div className="entity-name">
        <span>{summary.length ? (problem.partial ? '至少 ' : '') + summary.map(([name, count]) => name + ' ' + formatNumber(count ?? 0)).join(' · ') : '—'}</span>
        {samples && <TableValue title="差异样本" description={tableName(problem)} value={samples} />}
      </div>
    } },
    { title: '首次发现', render: ({ problem }) => formatDate(problem.first_seen_at ?? '') },
    { title: text.errorReason, render: ({ problem }) => <span className="wrap">{[problem.reason, problem.repair_reason, problem.more_differences && '仍有差异待处理'].filter(Boolean).join(' · ') || '—'}</span> },
  ]
  if (writable) problemColumns.push({
    title: text.actions,
    render: row => canRepair(row)
      ? <button className="button secondary small" disabled={busy} onClick={() => setRepairing(row)}>修复目标表</button>
      : row.state.cycle ? <span className="muted">等待检查完成</span> : '—',
  })
  const resultColumns: TableColumn<ConsistencyResult>[] = [
    { title: text.completeAt, render: result => formatDate(result.finished_at) },
    { title: text.consistency_checks, render: result => label(result.check_id) },
    { title: text.action, render: result => `${result.manual ? '手动' : '自动'} · ${text.checkActions[result.kind] ?? result.kind}` },
    { title: text.status, render: result => <Badge value={result.status} /> },
    { title: '耗时（ms）', render: result => formatNumber(result.duration_ms ?? 0) },
    { title: '检查结果', render: result => <div className="wrap">
      {counts(result.counts)}
      {result.kind === 'REPAIR' && <p>发出 {result.repair_commands ?? 0} 条命令，涉及 {result.repair_keys ?? 0} 个主键</p>}
      {!!result.samples?.length && <TableValue title="差异样本" description={label(result.check_id)}
        value={result.samples.map(sample => `${sample.schema}.${sample.table} · ${text.differenceKinds[sample.kind] ?? sample.kind} · ${JSON.stringify(sample.key?.values ?? [])}`).join('\n')} />}
    </div> },
    { title: text.message, render: result => <span className="wrap">{result.message || '—'}</span> },
  ]
  return <>
    <section className="panel task-panel">
      <div className="panel-heading">
        <h2>{text.checkProblems}</h2>
        {writable && repairable > 0 && <span className="muted">{repairable} 项差异可修复</span>}
      </div>
      {problems.length ? <PagedTable columns={problemColumns} rows={problems} rowKey={({ state, problem }) => `${state.id}/${tableName(problem)}`} resetKey={resetKey} />
        : <div className="task-empty">
          <Empty message={!ids.size ? '当前范围没有检查配置' : states.some(state => state.cycle) ? '检查进行中' : '暂无差异与异常'}
            description={results.length ? '检查覆盖范围和发现的差异可在执行记录中核对。' : '打开检查配置，执行一次检查即可查看差异。'} />
          <button className="button secondary" onClick={() => navigate('consistency_checks', filter, 'config')}>返回检查配置</button>
        </div>}
    </section>
    <section className="panel"><div className="panel-heading"><h2>{text.checkResults}</h2></div>
      {results.length ? <PagedTable columns={resultColumns} rows={results} rowKey={result => result.id} resetKey={resetKey} />
        : <Empty message="暂无执行记录" description="检查结束后会在这里显示结果。" />}
    </section>
    {writable && repairing && <RepairDialog row={repairing} onClose={() => setRepairing(undefined)} />}
  </>
}
