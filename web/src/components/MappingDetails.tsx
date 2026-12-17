import { useId } from 'react'
import { ArrowRight, Columns3, Database } from 'lucide-react'
import { text } from '../i18n'
import type { ColumnPair, DataMediaPair, Mapping, Snapshot } from '../model'
import { isSingleTablePair, referenceLabel } from '../schema'
import { MappingColumnScope, MappingPreview } from './MappingPresentation'
import { DataTable } from './UI'
import type { TableColumn } from './UI'

function MappingRuleDetails({ pair, snapshot }: { pair: DataMediaPair; snapshot: Snapshot }) {
  const heading = useId()
  const single = isSingleTablePair(pair), excluded = pair.column_mode === 'EXCLUDE'
  const columns = pair.columns ?? []
  const columnTable: TableColumn<ColumnPair>[] = [
    { title: text.columnMatchMode, render: column => <span className="mapping-rule-badge">{column.match_mode === 'REGEX' ? text.regexMatch : text.exactMatch}</span> },
    { title: text.sourceTableName, render: column => <code>{column.source_table}</code> },
    { title: text.sourceColumn, render: column => <code>{column.source}</code> },
    { title: '', render: () => <ArrowRight size={15} aria-hidden="true" /> },
    { title: text.targetTableName, render: column => <code>{column.target_table}</code> },
    { title: excluded ? text.columnResult : text.targetColumn, render: column => excluded ? <span className="mapping-column-excluded">{text.columnNotSynced}</span> : <code>{column.target}</code> },
  ]
  const options = [
    [text.sourceKeys, pair.source_table.key_columns?.join(', ') || text.automaticSourceKeys],
    [text.targetKeys, pair.target_table.key_columns?.join(', ') || text.automaticTargetKeys],
    [text.luaScript, pair.script_id ? referenceLabel(snapshot, 'scripts', pair.script_id) : text.scriptNone],
    [text.pullWeight, String(pair.pull_weight ?? 5)], [text.pushWeight, String(pair.push_weight ?? 5)],
  ]
  return <div className="mapping-form mapping-details">
    <div className="mapping-detail-context mapping-rule-only"><div className="mapping-rule-summary"><span className={`mapping-rule-badge ${single ? 'is-single' : ''}`}>{single ? text.singleTableRule : text.defaultMappingRule}</span><p>{single ? text.singleRuleEffect : text.defaultRuleEffect}</p></div></div>
    <div className="mapping-route" aria-label={text.tableMappingRoute}>{(['source', 'target'] as const).map(side => {
      const source = side === 'source', table = source ? pair.source_table : pair.target_table
      return <section className={`mapping-endpoint mapping-${side}`} key={side}><header><span className="mapping-endpoint-icon"><Database size={19} /></span><div><h3>{source ? text.mappingSource : text.mappingTarget}</h3><p>{source ? text.sourceMappingHint : text.targetMappingHint}</p></div></header><dl className="mapping-readonly-fields"><div><dt>{source ? text.sourceSchema : text.targetSchema}</dt><dd><code>{table.schema}</code></dd></div><div><dt>{source ? text.sourceTableName : text.targetTableName}</dt><dd><code>{table.name || '*'}</code>{(!table.name || table.name === '*') && <small>{source ? text.allSourceTables : text.keepSourceTableName}</small>}</dd></div></dl></section>
    }).flatMap((endpoint, index) => index === 0 ? [endpoint, <div className="mapping-route-arrow" key="arrow" aria-hidden="true"><span /><ArrowRight size={23} /><span /></div>] : [endpoint])}</div>
    <MappingPreview pair={pair} />
    <section className="mapping-fields-section" aria-labelledby={heading}><div className="mapping-section-heading"><div><h3 id={heading}>{text.columns}</h3><p>{columns.length ? excluded ? text.excludedColumnsSummary : text.includedColumnsSummary : text.allColumnsSummary}</p></div><span className="mapping-rule-badge">{text.options[pair.column_mode] ?? pair.column_mode}</span></div><MappingColumnScope pair={pair} />{!single && <p className="mapping-shared-columns">{text.mappingSharedColumnsHint}</p>}{columns.length ? <div className="mapping-detail-columns"><DataTable columns={columnTable} rows={columns} rowKey={(_, index) => String(index)} /></div> : <div className="mapping-columns-empty"><Columns3 size={22} /><strong>{text.allColumnsByName}</strong><span>{text.allColumnsReadonlyHint}</span></div>}</section>
    <section className="mapping-detail-options"><h3>{text.execution}</h3><dl>{options.map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}</dl></section>
    {pair.description && <section className="mapping-detail-description"><h3>{text.description}</h3><p>{pair.description}</p></section>}
  </div>
}

export function MappingDetails({ mapping, snapshot }: { mapping: Mapping; snapshot: Snapshot }) {
  const pipelines = snapshot.pipelines.filter(pipeline => pipeline.mapping_ids.includes(mapping.id))
  return <div className="mapping-configuration-details"><div className="mapping-configuration-summary"><h3>{mapping.name}</h3></div><div className="mapping-usage"><span>{text.mappingUsage}</span>{pipelines.length ? pipelines.map(pipeline => <strong key={pipeline.id}>{pipeline.name}</strong>) : <span>{text.unboundMapping}</span>}</div><MappingRuleDetails pair={mapping} snapshot={snapshot} /></div>
}
