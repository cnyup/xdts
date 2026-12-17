import { useEffect, useState } from 'react'
import { useConsole } from '../store'
import { PageTabs } from './PageTabs'
import { NodeLinks } from './NodeLinks'
import { useRelay } from '../stores/relayStore'
import type { Route } from '../stores/relayStore'
import { useVisibleInterval } from '../useVisibleInterval'
import { formatDate, formatNumber } from '../format'
import { text } from '../i18n'
import { FilterSelect, ResetFilters, SearchField } from './Filters'
import { PagedTable } from './Telemetry'
import { Badge, Empty, Modal } from './UI'
import type { TableColumn } from './UI'

const columns: TableColumn<Route>[] = [
  { title: '对端标识', render: (route) => <span className="mono wrap">{route.peer_id}</span> },
  {
    title: 'Device ID',
    render: (route) =>
      route.device_id ? (
        <details>
          <summary>{route.device_id.slice(0, 10)}…</summary>
          <span className="mono wrap">{route.device_id}</span>
        </details>
      ) : (
        '—'
      ),
  },
  { title: '发现来源', render: (route) => (route.lan ? '局域网' : route.global ? '全局发现' : '授权目录') },
  {
    title: '中继负载',
    render: (route) =>
      route.capacity ? (route.relay_only ? '专用 ' : '') + route.active + ' / ' + route.capacity : '—',
  },
  { title: '连接方式', render: (route) => <Badge value={route.mode} /> },
  { title: '中继节点', render: (route) => <span className="mono wrap">{route.via || '—'}</span> },
  { title: '数据流', render: (route) => formatNumber(route.streams) },
  { title: '端到端 RTT（ms）', render: (route) => (route.mode === 'offline' ? '—' : formatNumber(route.rtt_ms)) },
  { title: '重试次数', render: (route) => formatNumber(route.retries) },
]

export function TransportPage() {
  const routes = useConsole((s) => s.view === 'manager')
  const [help, setHelp] = useState(false)
  const [mode, setMode] = useState('')
  const [search, setSearch] = useState('')
  const { data, at, error, refresh, clear } = useRelay()
  useEffect(() => {
    void refresh()
    return clear
  }, [refresh, clear])
  useVisibleInterval(() => void refresh(), 5000, true)
  const term = search.trim().toLowerCase()
  const rows = (data?.routes ?? []).filter(
    (r) =>
      (!mode || mode === r.mode) &&
      [
        r.peer_id,
        r.device_id,
        r.via,
        text.states[r.mode.toUpperCase()],
        r.lan ? '局域网' : r.global ? '全局发现' : '授权目录',
      ].some((name) => name?.toLowerCase().includes(term)),
  )
  return (
    <>
      {error && (
        <div className="notification notification-error" role="alert">
          <span>{error}</span>
          <button className="text-link small" onClick={() => void refresh()}>
            {text.retry}
          </button>
        </div>
      )}
      {data ? (
        <>
          <div className="peer-guide">
            <p>
              <strong>直连优先</strong> 两端无法直连时，节点自动选择可用的单跳中继。
            </p>
            <button className="text-link" onClick={() => setHelp(true)}>
              如何使用中继
            </button>
          </div>
          <PageTabs
            standalone
            page="transport"
            label="网络视图"
            value={routes ? 'manager' : 'links'}
            tabs={[
              ['links', '节点间连接'],
              ['manager', '管理端连接'],
            ]}
          >
            {!routes ? (
              <NodeLinks reports={error ? [] : (data.node_reports ?? [])} manager={data.peer_id} />
            ) : (
              <>
                <section className="panel">
                  <div className="transport-header">
                    <div>
                      <strong>管理端</strong>
                      <span className="transport-id mono">{data.peer_id}</span>
                      <time>
                        {text.updated} {formatDate(at)}
                      </time>
                    </div>
                    <p className="mono">Device ID · {data.device_id}</p>
                  </div>
                  <dl className="transport-counters">
                    <div>
                      <dt>常驻设备</dt>
                      <dd>{formatNumber(data.relay.permanent)}</dd>
                    </div>
                    <div>
                      <dt>活跃桥接 / 容量</dt>
                      <dd>
                        {data.relay.active} / {data.relay.capacity}
                      </dd>
                    </div>
                    <div>
                      <dt>拒绝 / 未找到</dt>
                      <dd>
                        {data.relay.refused} / {data.relay.missing}
                      </dd>
                    </div>
                    <div>
                      <dt>转发字节</dt>
                      <dd>{formatNumber(data.relay.bytes)}</dd>
                    </div>
                    <div>
                      <dt>节点目录</dt>
                      <dd>{data.directory_ready ? `版本 ${data.directory_version}` : '尚未就绪'}</dd>
                    </div>
                    <div>
                      <dt>直连成功</dt>
                      <dd>{formatNumber(data.direct_dials)}</dd>
                    </div>
                    <div>
                      <dt>中继成功</dt>
                      <dd>{formatNumber(data.relay_dials)}</dd>
                    </div>
                    <div>
                      <dt>转发数据流</dt>
                      <dd>{formatNumber(data.relayed_streams)}</dd>
                    </div>
                    <div>
                      <dt>失败次数</dt>
                      <dd>{formatNumber(data.failures)}</dd>
                    </div>
                  </dl>
                </section>
                <section className="panel transport-routes">
                  <div className="panel-heading">
                    <h2>对端路由</h2>
                    <span className="muted">仅显示当前管理端观测到的连接</span>
                  </div>
                  <div className="table-toolbar">
                    <SearchField
                      label="搜索设备"
                      placeholder="搜索对端、Device ID 或中继"
                      value={search}
                      onChange={setSearch}
                    />
                    <FilterSelect
                      label="连接方式"
                      value={mode}
                      onChange={setMode}
                      options={['direct', 'relay', 'offline'].map((value) => ({
                        value,
                        label: text.states[value.toUpperCase()]!,
                      }))}
                    />
                    <ResetFilters
                      active={!!(search || mode)}
                      onReset={() => {
                        setSearch('')
                        setMode('')
                      }}
                    />
                  </div>
                  {data.routes?.length ? (
                    <PagedTable
                      columns={columns}
                      rows={rows}
                      resetKey={JSON.stringify([mode, search])}
                      rowKey={(route) => route.peer_id}
                    />
                  ) : (
                    <Empty message="暂无对端路由" description="节点连接到当前管理端后，路由信息将在这里显示。" />
                  )}
                </section>
              </>
            )}
          </PageTabs>
        </>
      ) : (
        !error && (
          <section className="panel">
            <p className="initial-loading" role="status">
              {text.connecting}
            </p>
          </section>
        )
      )}
      {help && (
        <Modal
          drawer
          title="如何使用中继"
          description="中继负责转发加密字节，管道的源和目标保持不变。"
          onClose={() => setHelp(false)}
        >
          <div className="dialog-body relay-guide">
            <h3>1. 选择两端能访问的机器</h3>
            <p>
              数据节点和管理端可以兼任中继。需要专用中继时，为它单独创建一个节点，生成并解压部署包。跨网段时填写两端都能访问的固定地址，默认监听
              TCP 8082。
            </p>
            <h3>2. 启动专用中继</h3>
            <p>把相同版本的 xdts 放在解压目录，运行以下命令。设备会自动配对和生成身份，无需手工准备证书。</p>
            <pre className="mono">./xdts relay --config node.yaml</pre>
            <p>保留部署目录。不要给专用中继绑定业务数据源或管道。</p>
            <h3>3. 直接创建 A → B 管道</h3>
            <p>
              当 A、B
              无法直连时，节点会自动尝试中继。已有连接在断开后重新选路。中继在线且负载为零也可能只是两个业务节点可以直连。
            </p>
            <h3>4. 确认实际路径</h3>
            <p>
              在「节点间连接」查管道和经过的中继。「管理端连接」展示管理端自己的会话及其对端上报的中继负载。两页的连接方式可能不同。
            </p>
          </div>
          <div className="dialog-footer">
            <button type="button" className="button secondary" onClick={() => setHelp(false)}>
              知道了
            </button>
            <button type="button" className="button primary" onClick={() => useConsole.getState().navigate('nodes')}>
              前往节点管理
            </button>
          </div>
        </Modal>
      )}
    </>
  )
}
