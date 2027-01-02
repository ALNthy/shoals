// Web UI 端到端测试（M28，Playwright + Chromium）：
// 覆盖上传与 SSE 状态更新、详情抽屉（概览/文件优先级/Peers/Trackers/限速/Esc 关闭）、
// 搜索/状态筛选/排序/多选批量操作与删除确认、设置对话框（全局限速/队列/主题/语言持久化）与
// 基础可访问性（图标按钮 aria-label、搜索框可访问名称）。

import { mkdtempSync, writeFileSync } from 'node:fs'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { expect, startAppServer, stopAppServer, test } from './fixtures'
import { makeData, prepareSingleFileTorrent, singleFileTorrent } from './torrent'

/** 创建用例私有的 torrent 文件临时目录。 */
function torrentDir(): string {
  return mkdtempSync(join(tmpdir(), 'shoals-e2e-t-'))
}

/** 轮询后端 API 直到满足条件（返回最后一次值）。 */
async function pollApi<T>(
  page: import('@playwright/test').Page,
  url: string,
  extract: (body: Record<string, unknown>) => T,
): Promise<T> {
  let last: T
  for (let attempt = 0; attempt < 80; attempt++) {
    const response = await page.request.get(url)
    const body = (await response.json()) as Record<string, unknown>
    last = extract(body)
    return last
  }
  return last!
}

test('uploads a torrent and shows live row state via SSE', async ({ page, app }) => {
  const torrentPath = prepareSingleFileTorrent(torrentDir(), app.outDir, 'alpha.bin', 40000)

  await page.goto(`${app.baseURL}/`)
  await expect(page.getByTestId('empty-state')).toBeVisible()

  await page.locator('[data-testid="file-input"]').setInputFiles(torrentPath)
  const row = page.getByTestId('torrent-row')
  await expect(row).toHaveCount(1)
  await expect(row).toContainText('alpha.bin')

  // 预置完整数据：重校验后由 SSE 1 Hz 快照更新为做种中。
  await expect(row.getByTestId('row-state')).toHaveText('做种中', { timeout: 10000 })
  await expect(row).toContainText('100%')
  await expect(page.getByTestId('filter-count-seeding')).toHaveText('1')
  // 传输总览来自 GET /api/v1/transfer 与 SSE transfer 事件：做种中计数 1、无连接。
  await expect(page.getByTestId('tide-fact-seeding').locator('dd')).toHaveText('1', {
    timeout: 5000,
  })
  await expect(page.getByTestId('tide-connections')).toHaveText('0')
})

test('detail drawer shows overview/files/peers/trackers and edits priority and limits', async ({
  page,
  app,
}) => {
  const torrentPath = prepareSingleFileTorrent(torrentDir(), app.outDir, 'bravo.bin', 40000)

  await page.goto(`${app.baseURL}/`)
  await page.locator('[data-testid="file-input"]').setInputFiles(torrentPath)
  const row = page.getByTestId('torrent-row')
  await expect(row.getByTestId('row-state')).toHaveText('做种中', { timeout: 10000 })

  // 点击行打开详情抽屉（hash 路由）。
  await row.click()
  await expect(page).toHaveURL(/#\/torrent\/\d+$/)
  const drawer = page.getByTestId('detail-drawer')
  await expect(drawer).toBeVisible()
  await expect(page.getByTestId('detail-title')).toHaveText('bravo.bin')
  await expect(page.getByTestId('detail-out-dir')).toHaveText(app.outDir)
  await expect(page.getByTestId('detail-state')).toHaveText('做种中')

  // 文件标签：把优先级改为 high（下拉即提交 PATCH files）。
  await drawer.getByRole('tab', { name: /文件/ }).click()
  const fileRow = drawer.getByTestId('file-row').first()
  await expect(fileRow).toContainText('bravo.bin')
  await fileRow.getByTestId('file-priority').selectOption('high')
  await expect
    .poll(async () => {
      const response = await page.request.get(`${app.baseURL}/api/v1/torrents/1`)
      const body = (await response.json()) as { files: { priority: string }[] }
      return body.files[0]?.priority
    })
    .toBe('high')

  // Peers / Trackers 标签：无连接、未配置 tracker 时显示空态。
  await drawer.getByRole('tab', { name: /Peers/ }).click()
  await expect(drawer.getByTestId('peers-empty')).toBeVisible()
  await drawer.getByRole('tab', { name: /Trackers/ }).click()
  await expect(drawer.getByTestId('trackers-empty')).toBeVisible()

  // 限速标签：设置每 torrent 下载限速 100 KB/s。
  await drawer.getByRole('tab', { name: /限速/ }).click()
  await page.locator('[data-testid="detail-limit-down"] input').fill('100')
  await page.getByTestId('detail-limits-save').click()
  await expect
    .poll(async () => {
      const response = await page.request.get(`${app.baseURL}/api/v1/torrents/1`)
      const body = (await response.json()) as { max_down_bps: number }
      return body.max_down_bps
    })
    .toBe(100 * 1024)

  // Esc 关闭抽屉并清空 hash 路由（可访问性）。
  await page.keyboard.press('Escape')
  await expect(drawer).toBeHidden()
  await expect(page).toHaveURL(/#\/$/)
})

test('search, status filter, sorting and bulk pause/resume/delete', async ({ page, app }) => {
  const dir = torrentDir()
  const alpha = prepareSingleFileTorrent(dir, app.outDir, 'alpha.bin', 30000)
  const beta = prepareSingleFileTorrent(dir, app.outDir, 'beta.bin', 20000)

  await page.goto(`${app.baseURL}/`)
  await page.locator('[data-testid="file-input"]').setInputFiles([alpha, beta])
  const rows = page.getByTestId('torrent-row')
  await expect(rows).toHaveCount(2)
  const row1 = page.locator('[data-testid="torrent-row"][data-id="1"]')
  const row2 = page.locator('[data-testid="torrent-row"][data-id="2"]')
  await expect(row1.getByTestId('row-state')).toHaveText('做种中', { timeout: 10000 })
  await expect(row2.getByTestId('row-state')).toHaveText('做种中', { timeout: 10000 })

  // 搜索按名称过滤。
  const search = page.locator('[data-testid="search-box"] input')
  await search.fill('beta')
  await expect(rows).toHaveCount(1)
  await expect(rows.first()).toContainText('beta.bin')
  await search.fill('')
  await expect(rows).toHaveCount(2)

  // 点击「名称」列头排序：升序 → 降序 → 升序；并检查 aria-sort。
  const nameHeader = page.getByTestId('col-name')
  await nameHeader.locator('button').click()
  await expect(nameHeader).toHaveAttribute('aria-sort', 'ascending')
  await expect(rows.first()).toContainText('alpha.bin')
  await nameHeader.locator('button').click()
  await expect(nameHeader).toHaveAttribute('aria-sort', 'descending')
  await expect(rows.first()).toContainText('beta.bin')
  await nameHeader.locator('button').click()
  await expect(rows.first()).toContainText('alpha.bin')

  // 行内暂停 beta → 状态筛选「已暂停」只剩 beta。
  await row2.getByTestId('row-pause').click()
  await expect(row2.getByTestId('row-state')).toHaveText('已暂停', { timeout: 8000 })
  await page.getByTestId('filter-paused').click()
  await expect(rows).toHaveCount(1)
  await expect(rows.first()).toContainText('beta.bin')
  await expect(page.getByTestId('filter-count-paused')).toHaveText('1')
  await page.getByTestId('filter-all').click()
  await expect(rows).toHaveCount(2)

  // 全选 → 工具栏暂停 → 两行都暂停；再恢复 → 都回到做种中。
  const selectAll = page.getByRole('checkbox', { name: '全选当前列表' })
  await selectAll.click()
  await expect(page.getByTestId('toolbar-pause')).toBeEnabled()
  await page.getByTestId('toolbar-pause').click()
  await expect(row1.getByTestId('row-state')).toHaveText('已暂停', { timeout: 8000 })
  await expect(row2.getByTestId('row-state')).toHaveText('已暂停', { timeout: 8000 })
  await page.getByTestId('toolbar-resume').click()
  await expect(row1.getByTestId('row-state')).toHaveText('做种中', { timeout: 10000 })
  await expect(row2.getByTestId('row-state')).toHaveText('做种中', { timeout: 10000 })

  // 选中集合仍在：直接点击工具栏删除 → 确认对话框 → 列表清空。
  await page.getByTestId('toolbar-delete').click()
  const modal = page.getByTestId('delete-modal')
  await expect(modal).toBeVisible()
  await expect(modal).toContainText('2')
  await page.getByTestId('delete-confirm').click()
  await expect(page.getByTestId('empty-state')).toBeVisible()
  await expect(page.getByTestId('torrent-row')).toHaveCount(0)
})

test('settings modal saves limits, theme and locale persist, basic accessibility', async ({
  page,
  app,
}) => {
  await page.goto(`${app.baseURL}/`)

  // 基础可访问性：图标按钮与搜索框具有可访问名称。
  await expect(page.getByTestId('add-torrent')).toHaveAttribute('aria-label', /.+/)
  await expect(page.getByTestId('toolbar-settings')).toHaveAttribute('aria-label', /.+/)
  await expect(page.locator('[data-testid="search-box"] input')).toHaveAttribute(
    'aria-label',
    /.+/,
  )
  await expect(page.locator('[data-testid="search-box"] input')).toHaveAttribute(
    'placeholder',
    /.+/,
  )

  // 设置对话框：速度（全局下载限速 512 KB/s）+ 队列（最大同时下载 3）一次保存。
  await page.getByTestId('toolbar-settings').click()
  const modal = page.getByTestId('settings-modal')
  await expect(modal).toBeVisible()
  await page.locator('[data-testid="settings-down"] input').fill('512')
  await modal.getByRole('tab', { name: /队列/ }).click()
  await page.locator('[data-testid="settings-max-downloads"] input').fill('3')
  await page.getByTestId('settings-save').click()
  await expect(modal).toBeHidden()
  await expect
    .poll(async () => {
      const body = (await (
        await page.request.get(`${app.baseURL}/api/v1/session`)
      ).json()) as { max_down_bps: number; max_active_downloads: number }
      return `${body.max_down_bps}:${body.max_active_downloads}`
    })
    .toBe(`${512 * 1024}:3`)

  // Web UI 标签：深色主题 + English 立即生效；关闭后刷新保持（localStorage 持久化）。
  await page.getByTestId('toolbar-settings').click()
  await modal.getByRole('tab', { name: /Web UI/ }).click()
  await modal.getByText('深色', { exact: true }).click()
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark')
  await modal.getByText('English', { exact: true }).click()
  await expect(page.getByTestId('add-torrent')).toContainText('Add Torrent')
  await page.getByTestId('settings-cancel').click()
  await expect(modal).toBeHidden()

  await page.reload()
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark')
  await expect(page.getByTestId('add-torrent')).toContainText('Add Torrent')
  await expect(page.getByTestId('empty-state')).toContainText('No torrents yet')
  await expect(page.locator('html')).toHaveAttribute('lang', 'en')
})

test('token auth: browser opens via ?token= and API/SSE/upload work', async ({ page }) => {
  const app = await startAppServer(['--token', 'e2e-secret'])
  try {
    // 无令牌打开首页：401（页面为纯文本提示）。
    const denied = await page.goto(`${app.baseURL}/`)
    expect(denied?.status()).toBe(401)
    expect(await page.textContent('body')).toContain('需要访问令牌')

    // 首次用 ?token= 打开：页面加载、地址栏移除令牌（localStorage 保存）。
    const torrentPath = prepareSingleFileTorrent(torrentDir(), app.outDir, 'golf.bin', 30000)
    const allowed = await page.goto(`${app.baseURL}/?token=e2e-secret`)
    expect(allowed?.status()).toBe(200)
    expect(page.url()).not.toContain('token=')
    await expect(page.getByTestId('empty-state')).toBeVisible()

    // 前端从 localStorage 取令牌：上传（Authorization）与 SSE（?token=）都正常。
    await page.locator('[data-testid="file-input"]').setInputFiles(torrentPath)
    const row = page.getByTestId('torrent-row')
    await expect(row).toHaveCount(1)
    await expect(row.getByTestId('row-state')).toHaveText('做种中', { timeout: 10000 })
    await expect(page.getByTestId('conn-status')).toHaveAttribute('aria-label', '已连接后端')
  } finally {
    await stopAppServer(app)
  }
})

test('adds a torrent by link through the add dialog', async ({ page, app }) => {
  // 本地 HTTP 源提供 `.torrent` 文件（预置数据完整 → 添加后直接做种）。
  const data = makeData(24_000, 33)
  writeFileSync(join(app.outDir, 'linked.bin'), data)
  const torrent = singleFileTorrent('linked.bin', data)
  let requests = 0
  const httpServer = createServer((_req, res) => {
    requests += 1
    res.writeHead(200, { 'content-type': 'application/x-bittorrent' })
    res.end(torrent)
  })
  await new Promise<void>((resolve) => httpServer.listen(0, '127.0.0.1', resolve))
  const port = (httpServer.address() as AddressInfo).port
  try {
    await page.goto(`${app.baseURL}/`)
    // 点击「添加 Torrent」打开添加对话框（含链接输入与文件选择）。
    await page.getByTestId('add-torrent').click()
    const modal = page.getByTestId('add-modal')
    await expect(modal).toBeVisible()

    // 非法链接：对话框内显示错误并保持打开。
    await page.locator('[data-testid="add-link-box"] input').fill('ftp://example.com/x.torrent')
    await page.getByTestId('add-link-submit').click()
    await expect(page.getByTestId('add-link-error')).toContainText('链接格式不支持')

    // 合法 HTTP `.torrent` 链接：后端下载并添加 → 对话框关闭 → 列表出现并做种。
    await page
      .locator('[data-testid="add-link-box"] input')
      .fill(`http://127.0.0.1:${port}/linked.torrent`)
    await page.getByTestId('add-link-submit').click()
    await expect(modal).toBeHidden()
    const row = page.getByTestId('torrent-row')
    await expect(row).toHaveCount(1)
    await expect(row).toContainText('linked.bin')
    await expect(row.getByTestId('row-state')).toHaveText('做种中', { timeout: 10000 })
    expect(requests).toBeGreaterThan(0)
  } finally {
    await new Promise<void>((resolve) => httpServer.close(() => resolve()))
  }
})
