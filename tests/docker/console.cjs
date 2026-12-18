const assert = require('node:assert/strict')
const { readFileSync } = require('node:fs')
const { chromium } = require(process.argv[2])

const desktopViewport = { width: 1440, height: 1000 }
const narrowViewport = { width: 390, height: 844 }
const longGTID = Array.from({ length: 80 }, (_, index) =>
  `12345678-abcd-4321-0000-${String(index + 1).padStart(12, '0')}:1-100000`,
).join(',\n')

async function verifyFirstRun(context, url, errors) {
  const page = await context.newPage()
  await page.setViewportSize(narrowViewport)
  page.setDefaultTimeout(15_000)
  page.on('pageerror', error => errors.push(error.message))
  try {
    await page.addInitScript(() => { window.EventSource = undefined })
    await page.route('**/api/snapshot', route => route.fulfill({ json: { revision: 1 } }))
    await page.goto(new URL('#/overview', url).href)
    await page.getByRole('heading', { name: '配置第一条同步管道' }).waitFor()
    assert.equal(await page.getByText('写入和延迟趋势', { exact: true }).count(), 0)

    const menu = page.getByRole('button', { name: '打开导航' })
    await menu.click()
    await page.getByRole('button', { name: '关闭导航', exact: true }).waitFor()
    await page.keyboard.press('Escape')
    await page.waitForFunction(() => document.activeElement?.getAttribute('aria-label') === '打开导航')
    await page.getByRole('button', { name: '注册节点', exact: true }).click()
    const editor = page.getByRole('dialog', { name: /新建.*节点/ })
    await editor.getByLabel('名称').waitFor()
    await editor.getByRole('button', { name: '取消', exact: true }).click()
    await editor.waitFor({ state: 'hidden' })
    assert.match(new URL(page.url()).hash, /^#\/nodes$/)
  } finally {
    await page.close()
  }
}

async function verifyReadOnlyWorkspace(context, url, errors) {
  const page = await context.newPage()
  page.setDefaultTimeout(15_000)
  page.on('pageerror', error => errors.push(error.message))
  try {
    await page.addInitScript(() => { window.EventSource = undefined })
    await page.route('**/api/session', async route => {
      const response = await route.fetch()
      await route.fulfill({ response, json: { ...await response.json(), role: 'VIEWER' } })
    })
    await page.goto(new URL('#/transport', url).href)
    await page.getByRole('alert').filter({ hasText: '当前账号没有访问此页面的权限。' }).waitFor()
    await page.getByRole('link', { name: '返回工作台' }).click()
    await page.getByRole('heading', { level: 1, name: '运行总览' }).waitFor()
    assert.equal(await page.getByRole('button', { name: '新建管道' }).count(), 0)
    const adminGroup = page.getByRole('button', { name: '管理设置' })
    if (await adminGroup.getAttribute('aria-expanded') === 'false') await adminGroup.click()
    await page.getByRole('link', { name: '操作审计' }).waitFor()
    assert.equal(await page.getByRole('link', { name: '用户管理' }).count(), 0)
  } finally {
    await page.close()
  }
}

async function verifyNavigation(page, url) {
  const nav = page.getByRole('navigation', { name: '主导航' })
  await nav.getByRole('link', { name: '同步管道', exact: true }).waitFor()
  assert.equal(await nav.getByRole('link', { name: 'P2P 网络', exact: true }).count(), 0)
  await nav.getByRole('button', { name: '监控与排障' }).click()
  await nav.getByRole('link', { name: 'P2P 网络', exact: true }).waitFor()

  await page.keyboard.press('Control+k')
  const search = page.getByRole('combobox', { name: '搜索页面或资源' })
  await search.fill('GTID')
  await search.press('Enter')
  await page.getByRole('heading', { name: '同步位点', exact: true }).waitFor()
  await page.goBack()
  await page.getByRole('heading', { name: '运行总览', exact: true }).waitFor()

  const folded = nav.locator('button[aria-expanded="false"]')
  while (await folded.count()) await folded.first().click()
  const pages = await nav.getByRole('link').evaluateAll(links =>
    links.map(link => ({ href: link.getAttribute('href'), name: link.getAttribute('aria-label') })),
  )
  assert.equal(pages.length, 21, 'Administrator can navigate to all console pages')
  for (const viewport of [desktopViewport, narrowViewport]) {
    await page.setViewportSize(viewport)
    for (const item of pages) {
      await page.goto(new URL(item.href, url).href)
      await page.getByRole('main', { name: item.name, exact: true })
        .getByRole('heading', { level: 1, name: item.name, exact: true }).waitFor()
      const { width, content } = await page.evaluate(() => ({
        width: document.documentElement.clientWidth,
        content: document.documentElement.scrollWidth,
      }))
      assert.ok(content <= width + 1, `${item.name} at ${viewport.width}px fits the page (${content} / ${width})`)
    }
  }
  await page.setViewportSize(desktopViewport)
}

async function tableLayout(trigger) {
  return trigger.evaluate(button => {
    const table = button.closest('table')
    const scroll = table.closest('.table-scroll')
    const origin = table.getBoundingClientRect()
    function box(element) {
      const { x, y, width, height } = element.getBoundingClientRect()
      return [x - origin.x, y - origin.y, width, height]
    }
    return {
      table: box(table),
      columns: Array.from(table.tHead.rows[0].cells, box),
      rows: Array.from(table.tBodies[0].rows, row => [box(row), ...Array.from(row.cells, box)]),
      scrollWidth: scroll.scrollWidth,
      clientWidth: scroll.clientWidth,
    }
  })
}

async function verifyValueDialog(page, title, expected, checkScroll = false) {
  const selector = `td[data-label="${title}"] button[aria-haspopup="dialog"]`
  const trigger = page.locator(selector).first()
  const dialog = page.getByRole('dialog', { name: title, exact: true })
  for (const viewport of [desktopViewport, narrowViewport]) {
    await page.setViewportSize(viewport)
    await trigger.scrollIntoViewIfNeeded()
    const before = await tableLayout(trigger)
    const label = `${title} at ${viewport.width}px`
    await trigger.click()
    await dialog.waitFor()
    const value = dialog.locator('pre')
    const close = await dialog.getByRole('button', { name: '关闭', exact: true }).boundingBox()
    const frame = await dialog.boundingBox()
    assert.ok(close && frame && close.x + close.width <= frame.x + frame.width, `${label} close button fits`)
    assert.equal(await value.textContent(), expected, `${label} value`)
    assert.deepEqual(await tableLayout(trigger), before, `${label} table while open`)
    if (checkScroll) {
      const scrolls = await value.evaluate(pre => pre.parentElement.scrollHeight > pre.parentElement.clientHeight)
      assert.equal(scrolls, true, `${label} scrollable value`)
    }
    await page.keyboard.press('Escape')
    await dialog.waitFor({ state: 'hidden' })
    await page.waitForFunction(selector => document.querySelector(selector) === document.activeElement, selector)
    assert.deepEqual(await tableLayout(trigger), before, `${label} table after close`)
  }
}

async function verifyTableDialogs(context, url, errors) {
  const page = await context.newPage()
  page.setDefaultTimeout(15_000)
  page.on('pageerror', error => errors.push(error.message))
  try {
    const transportResponse = await page.request.post(new URL('/api/transport', url).href, {
      headers: { 'X-XDTS-Request': '1' },
      data: {},
    })
    assert.equal(transportResponse.ok(), true, 'Manager transport response')
    const transport = await transportResponse.json()
    const deviceID = transport.routes
      .toSorted((a, b) => Number(b.mode === 'offline') - Number(a.mode === 'offline'))
      .find(route => route.device_id)?.device_id
    assert.ok(deviceID, 'At least one connected peer reports a Device ID')
    await page.route('**/api/transport', route => route.fulfill({ json: transport }))
    await page.goto(new URL('#/transport?view=manager', url).href)
    await verifyValueDialog(page, 'Device ID', deviceID)

    // Replace positions only in this test tab and prevent the event stream from overwriting the fixture.
    await page.addInitScript(() => { window.EventSource = undefined })
    await page.route('**/api/snapshot', async route => {
      const response = await route.fetch()
      const snapshot = await response.json()
      const pipeline = snapshot.pipelines.find(pipeline => pipeline.name === 'ad')
      assert.ok(pipeline?.select_nodes?.[0], 'A → D SELECT node exists')
      const at = new Date().toISOString()
      snapshot.statuses = [{
        node_id: pipeline.select_nodes[0],
        pipeline_id: pipeline.id,
        stage: 'SELECT',
        status: 'RUNNING',
        position: { file: 'mysql-bin.000001', offset: 4, gtid: longGTID },
        position_at: at,
        at,
      }]
      await route.fulfill({ response, json: snapshot })
    })
    await page.goto(new URL('#/positions', url).href)
    await page.reload()
    await verifyValueDialog(page, 'GTID', longGTID, true)
  } finally {
    await page.close()
  }
}

async function main() {
  const { url, password } = JSON.parse(readFileSync(0, 'utf8'))
  const browser = await chromium.launch({ headless: true })
  try {
    const context = await browser.newContext({ viewport: desktopViewport })
    const page = await context.newPage()
    page.setDefaultTimeout(15_000)
    const errors = []
    page.on('pageerror', error => errors.push(error.message))
    const navigation = page.getByRole('navigation', { name: '主导航' })
    await page.goto(url)
    await page.getByPlaceholder('请输入用户名').fill('admin')
    await page.getByPlaceholder('请输入密码').fill(password)
    await page.getByRole('button', { name: '登录', exact: true }).click()
    await verifyNavigation(page, url)
    await verifyFirstRun(context, url, errors)
    await verifyReadOnlyWorkspace(context, url, errors)
    await navigation.getByRole('link', { name: '同步管道', exact: true }).click()
    for (const edge of ['ab', 'ba', 'bc', 'ad']) {
      await page.getByRole('main').getByRole('button', { name: edge, exact: true }).first().waitFor()
    }
    await navigation.getByRole('link', { name: '全量同步', exact: true }).click()
    await page.getByRole('main').getByRole('button', { name: 'ad', exact: true }).first().waitFor()
    await navigation.getByRole('link', { name: '节点管理', exact: true }).click()
    await page.getByRole('main').getByRole('button', { name: 'relay', exact: true }).first().waitFor()
    await navigation.getByRole('link', { name: 'P2P 网络', exact: true }).click()
    await page.getByRole('button', { name: '如何使用中继', exact: true }).waitFor()
    await verifyTableDialogs(context, url, errors)
    await page.getByRole('button', { name: '退出登录', exact: true }).click()
    await page.getByPlaceholder('请输入用户名').waitFor()
    assert.deepEqual(errors, [])
    console.log('Console first-run guide, keyboard navigation, 21 pages, Device ID and GTID dialogs at desktop and narrow widths, and logout verified')
  } finally {
    await browser.close()
  }
}

main().catch(error => {
  console.error(error.message)
  process.exitCode = 1
})
