// Playwright 测试夹具（M28）：每个用例独立启动/销毁一个真实 `btd serve` 子进程，
// 使用随机端口（`--port 0 --listen-port 0`）与独立临时下载目录；cwd 设为仓库根以托管 `web/dist`。

import { test as base, expect } from '@playwright/test'
import { spawn, type ChildProcess } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'

/** 已启动的 `btd serve` 后端信息。 */
export interface AppServer {
  /** 后端地址（`http://127.0.0.1:<port>`）。 */
  baseURL: string
  /** 默认下载目录（临时目录；测试可向其预置完整数据）。 */
  outDir: string
  /** 后端子进程。 */
  proc: ChildProcess
}

/**
 * 启动一个 `btd serve` 实例（M29：`extraArgs` 追加到 `--out` 之后，例如 `['--token', 'xxx']`）
 * 并等待 stderr 打印 `listening on http://...`。
 */
export async function startAppServer(extraArgs: string[] = []): Promise<AppServer> {
  const repoRoot = resolve(process.cwd(), '..')
  const exe = process.platform === 'win32' ? 'btd.exe' : 'btd'
  const bin = process.env.BTD_BIN ?? join(repoRoot, 'target', 'debug', exe)
  const outDir = mkdtempSync(join(tmpdir(), 'shoals-e2e-out-'))
  const proc = spawn(
    bin,
    // 测试禁公网：默认 --no-dht 关闭 DHT（避免向默认 bootstrap 发 DNS/UDP）。
    ['serve', '--port', '0', '--listen-port', '0', '--no-dht', '--out', outDir, ...extraArgs],
    {
      cwd: repoRoot,
      stdio: ['ignore', 'ignore', 'pipe'],
    },
  )
  const baseURL = await new Promise<string>((resolveUrl, rejectUrl) => {
    let stderr = ''
    // 按完整行解析监听地址：stderr 分块到达时不能对半行做正则匹配（否则可能截到不完整的端口）。
    let pending = ''
    let resolved = false
    const timer = setTimeout(() => rejectUrl(new Error(`btd serve 启动超时：\n${stderr}`)), 15000)
    proc.stderr?.on('data', (chunk: Buffer) => {
      const text = chunk.toString('utf8')
      stderr += text
      pending += text
      let newline = pending.indexOf('\n')
      while (newline >= 0 && !resolved) {
        const line = pending.slice(0, newline).trim()
        pending = pending.slice(newline + 1)
        if (line.startsWith('listening on http://')) {
          resolved = true
          clearTimeout(timer)
          resolveUrl(line.slice('listening on '.length))
          return
        }
        newline = pending.indexOf('\n')
      }
    })
    proc.on('exit', (code) => {
      clearTimeout(timer)
      if (!resolved) rejectUrl(new Error(`btd serve 提前退出（${code}）：\n${stderr}`))
    })
  })
  return { baseURL, outDir, proc }
}

/** 停止服务并清理临时下载目录。 */
export async function stopAppServer(server: AppServer): Promise<void> {
  server.proc.kill()
  await new Promise<void>((done) => {
    if (server.proc.exitCode !== null) {
      done()
      return
    }
    const timer = setTimeout(() => done(), 3000)
    server.proc.once('exit', () => {
      clearTimeout(timer)
      done()
    })
  })
  rmSync(server.outDir, { recursive: true, force: true })
}

/** 扩展的 `test`：提供 `app` fixture（独立后端与下载目录）。 */
export const test = base.extend<{ app: AppServer }>({
  app: async ({}, use) => {
    const server = await startAppServer()
    await use(server)
    await stopAppServer(server)
  },
})

export { expect }
