import { PageTabs } from './PageTabs'
import { accessible } from '../navigation'
import { useState } from 'react'
import { isThresholdMonitor, thresholdUnit } from '../alarm'
import { formatDate } from '../format'
import { useHistoryQuery } from '../history'
import { text } from '../i18n'
import type { AlarmEvent } from '../model'
import { referenceLabel } from '../schema'
import { useConsole } from '../store'
import { useTimeRange } from '../timeRange'
import { currentAlarms } from '../operations'
import { FilterSelect, ResetFilters } from './Filters'
import { HistoryTable, PagedTable } from './Telemetry'
import { TimeRangeFields } from './TimeRangeFields'
import { Badge } from './UI'
import type { TableColumn } from './UI'

// 状态筛选的取值就是历史查询的 status 参数：服务端按 recovered 标志匹配，"true" 是已恢复，"false" 是告警中。
const statusOptions = [
  { value: 'false', state: 'ALARMING' },
  { value: 'true', state: 'RECOVERED' },
].map(({ value, state }) => ({ value, label: text.states[state] ?? state }))

// observedValue 展示事件的观测值：按阈值判定的监控项带“秒”，数据一致性带“个周期”，零值在 proto JSON 里会缺失，缺失显示为“—”。
function observedValue(event: AlarmEvent, monitor: string | undefined): string {
  const value = event.value
  if (!value) return '—'
  const shown = String(Number(value.toFixed(2)))
  return monitor !== undefined && isThresholdMonitor(monitor) ? `${shown} ${thresholdUnit(monitor)}` : shown
}

// AlarmsPage 列出告警记录：按管道、状态和时间范围向服务端查询历史。
// 从概览的“未恢复告警”进来时带着状态筛选，使用每条现存规则的最后一次事件，避免显示已恢复的历史通知。
export function AlarmsPage() {
  const navigate = useConsole((state) => state.navigate)
  const snapshot = useConsole((state) => state.snapshot)
  const arrival = useConsole((state) => state.filter)
  const [pipeline, setPipeline] = useState('')
  const view = useConsole((s) => s.view)
  const user = useConsole((s) => s.user)
  const current = view === 'current' || (view !== 'history' && arrival !== 'RECOVERED')
  const logs = !!user && accessible('logs', user.role, snapshot.roles)
  const checks = !!user && accessible('consistency_checks', user.role, snapshot.roles)
  const [status, setStatus] = useState(arrival === 'RECOVERED' ? 'true' : '')
  const timeRange = useTimeRange()
  const active = currentAlarms(snapshot)
  const history = useHistoryQuery<AlarmEvent>(
    'alarms',
    !current,
    timeRange.resolved,
    { pipeline_id: pipeline, status },
    timeRange.refreshVersion,
  )
  const monitors = new Map(snapshot.alarm_rules.map((rule) => [rule.id, rule.monitor_name]))
  const columns: TableColumn<AlarmEvent>[] = [
    { title: text.at, render: (event) => <span className="mono subtle nowrap">{formatDate(event.at)}</span> },
    { title: text.pipeline, render: (event) => referenceLabel(snapshot, 'pipelines', event.pipeline_id) },
    { title: text.rule, render: (event) => referenceLabel(snapshot, 'alarm_rules', event.rule_id) },
    { title: text.status, render: (event) => <Badge value={event.recovered === true ? 'RECOVERED' : 'ALARMING'} /> },
    {
      title: text.value,
      render: (event) => <span className="nowrap">{observedValue(event, monitors.get(event.rule_id))}</span>,
    },
    {
      title: text.actions,
      render: (event) =>
        checks && monitors.get(event.rule_id) === 'CONSISTENCY' ? (
          <button
            className="text-link small"
            onClick={() => navigate('consistency_checks', event.pipeline_id, 'results')}
          >
            {text.consistency_checks}
          </button>
        ) : logs ? (
          <button className="text-link small" onClick={() => navigate('logs', event.pipeline_id)}>
            查看日志
          </button>
        ) : (
          '—'
        ),
    },
    { title: text.message, render: (event) => <span className="wrap">{event.message || '—'}</span> },
  ]
  return (
    <section className="panel">
      <PageTabs
        page="alarms"
        label="告警视图"
        value={current ? 'current' : 'history'}
        tabs={[
          ['current', '未恢复告警 · ' + active.length],
          ['history', '告警历史'],
        ]}
      >
        <div className="table-toolbar">
          <FilterSelect
            label={text.pipeline}
            value={pipeline}
            onChange={setPipeline}
            options={snapshot.pipelines.map((item) => ({ value: item.id, label: item.name }))}
          />
          {!current && <FilterSelect label={text.status} value={status} onChange={setStatus} options={statusOptions} />}
          <ResetFilters
            active={!!(pipeline || (!current && status))}
            range={current ? undefined : timeRange}
            onReset={() => {
              setPipeline('')
              setStatus('')
            }}
          />
          {!current && (
            <>
              <span className="toolbar-space" />
              <TimeRangeFields range={timeRange} />
            </>
          )}
        </div>
        {current ? (
          <PagedTable
            columns={columns}
            rows={active.filter((item) => !pipeline || item.pipeline_id === pipeline)}
            resetKey={pipeline}
            rowKey={(event) => event.id}
          />
        ) : (
          <HistoryTable columns={columns} history={history} rowKey={(event) => event.id} />
        )}
      </PageTabs>
    </section>
  )
}
