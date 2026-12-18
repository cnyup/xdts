import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import process from 'node:process'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { chromium } from 'playwright'

// Requires a fresh disposable MySQL service; never use a deployment config.
test('embedded console: login, live workspace, reload, logout', { timeout: 60000 }, async t => {
  const port = Number(process.env.XDTS_TEST_MYSQL_PORT)
  assert.ok(Number.isInteger(port) && port > 0 && port <= 65535, 'set XDTS_TEST_MYSQL_PORT')
  const dir = await mkdtemp(join(tmpdir(), 'xdts-browser-'))
  const password = 'Test!' + randomUUID()
  const url = 'http://127.0.0.1:18083'
  await writeFile(join(dir, 'manager.yaml'), 'apiVersion: core.mysql.xdts.io/v1alpha1\nkind: ManagerConfiguration\nspec:\n  manager:\n    adminUsername: admin\n')
  const child = spawn(resolve(process.env.XDTS_TEST_BINARY || '../bin/xdts'), ['manager', '--config', 'manager.yaml'], {
    cwd: dir, stdio: ['ignore', 'inherit', 'inherit'],
    env: {
      PATH: process.env.PATH, HOME: dir,
      DTS_MANAGER_SCHEMA_DSN: `integration:${process.env.XDTS_TEST_MYSQL_PASSWORD}@tcp(127.0.0.1:${port})/xdts_test?parseTime=true`,
      DTS_MANAGER_ADMIN_PASSWORD: password, DTS_MANAGER_ADMIN_USERNAME: 'admin',
      DTS_MANAGER_LISTEN: '127.0.0.1:18083', DTS_P2P_LISTEN: '127.0.0.1:18084', DTS_P2P_ADVERTISE: 'tls://127.0.0.1:18084',
    },
  })
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null && child.pid) {
      const done = once(child, 'exit')
      child.kill('SIGTERM')
      await done
    }
    await rm(dir, { recursive: true, force: true })
  })
  const browser = await chromium.launch({ channel: process.env.XDTS_TEST_CHROME_CHANNEL || undefined })
  t.after(() => browser.close())
  const page = await browser.newPage()
  page.setDefaultTimeout(10000)
  const errors = []
  page.on('pageerror', e => errors.push(e.message))
  page.on('response', response => {
    if (response.status() >= 400 && response.status() !== 401) errors.push(`${response.status()} ${new globalThis.URL(response.url()).pathname}`)
  })
  // Static files are served before the Manager owns its state and accepts login.
  const ready = () => globalThis.fetch(`${url}/readyz`).then(r => r.ok, () => false)
  for (let i = 0; i < 200 && !(await ready()); i++) {
    assert.equal(child.exitCode, null, 'manager stopped')
    await delay(100)
  }
  assert.ok(await ready(), 'manager not ready for API requests')
  await page.goto(url, { waitUntil: 'domcontentloaded' })
  const login = page.getByRole('heading', { name: '登录控制台' })
  await login.waitFor()
  await page.locator('#username').fill('admin')
  await page.locator('#password').fill(password)
  await page.getByRole('button', { name: '登录', exact: true }).click()
  const logout = page.getByRole('button', { name: '退出登录' })
  await logout.waitFor()
  await page.getByText('实时更新', { exact: true }).first().waitFor()
  await page.reload({ waitUntil: 'domcontentloaded' })
  await logout.click()
  await login.waitFor()
  await page.reload({ waitUntil: 'domcontentloaded' })
  await login.waitFor()
  assert.deepEqual(errors, [])
})
