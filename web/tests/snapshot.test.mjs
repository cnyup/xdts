import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createServer } from 'vite'

// Use the actual store and HTTP decoder, controlling only the response order.
test('HTTP refresh keeps overlapping SSE collections and updates the rest', async t => {
  const server = await createServer({ configFile: false, server: { middlewareMode: true, hmr: false, watch: null }, optimizeDeps: { noDiscovery: true } })
  t.after(() => server.close())
  const { useConsole } = await server.ssrLoadModule('/src/store.ts')
  globalThis.window = { location: { origin: 'http://localhost' } }
  t.after(() => { delete globalThis.window })
  const { receive, refresh } = useConsole.getState()
  useConsole.setState({ user: { id: 'operator' } })
  receive({ revision: '10', nodes: [{ id: 'A' }] }, true)
  const nodes = useConsole.getState().snapshot.nodes
  const response = Promise.withResolvers()
  t.mock.method(globalThis, 'fetch', () => response.promise)
  const pending = refresh(true)
  receive({ metrics: [{ id: 'new' }] }, false)
  assert.equal(useConsole.getState().snapshot.nodes, nodes)
  receive({ logs: [{ id: 'transient' }] }, false)
  receive({ logs: null }, false)
  response.resolve(globalThis.Response.json({
    revision: 10, nodes: [{ id: 'A' }], metrics: [{ id: 'old' }],
    logs: [{ id: 'transient' }], commands: [{ id: 'completed' }],
  }))
  await pending
  const state = useConsole.getState()
  assert.equal(state.error, '')
  assert.equal(state.snapshot.metrics[0].id, 'new')
  assert.deepEqual(state.snapshot.commands, [{ id: 'completed' }])
  assert.deepEqual(state.snapshot.logs, [])
  assert.equal(state.refreshVersion, 1)
  assert.equal(state.loading, false)
  receive({ metrics: null }, false)
  assert.deepEqual(useConsole.getState().snapshot.metrics, [])
  t.mock.method(globalThis, 'fetch', async () => globalThis.Response.json({ revision: 10, metrics: [{ id: 'old' }] }))
  await refresh()
  assert.equal(useConsole.getState().error, '')
  assert.equal(useConsole.getState().snapshot.metrics[0].id, 'old')
})
