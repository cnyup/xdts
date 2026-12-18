import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createServer } from 'vite'

// Use the actual store and HTTP decoder, controlling only the response order.
test('HTTP refresh cannot roll back an overlapping SSE update', async t => {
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
  response.resolve(globalThis.Response.json({ revision: 10, metrics: [{ id: 'old' }] }))
  await pending
  const state = useConsole.getState()
  assert.equal(state.error, '')
  assert.equal(state.snapshot.metrics[0].id, 'new')
  assert.equal(state.snapshot.nodes, nodes)
  assert.equal(state.refreshVersion, 1)
  assert.equal(state.loading, false)
  receive({ metrics: null }, false)
  assert.deepEqual(useConsole.getState().snapshot.metrics, [])
  t.mock.method(globalThis, 'fetch', async () => globalThis.Response.json({ revision: 10, metrics: [{ id: 'old' }] }))
  await refresh()
  assert.equal(useConsole.getState().error, '')
  assert.equal(useConsole.getState().snapshot.metrics[0].id, 'old')
})
