import { defineConfig, devices } from '@playwright/test'

// E2E（M28）：Chromium、单 worker、离线运行。每个用例的 fixture 启动真实 `btd serve`
// （cwd 为仓库根，托管已构建的 `web/dist`；运行前需 `cargo build -p btd` 与 `npm run build`）。
export default defineConfig({
  testDir: './e2e',
  timeout: 30_000,
  expect: { timeout: 8_000 },
  fullyParallel: false,
  workers: 1,
  retries: 0,
  reporter: [['list']],
  use: {
    trace: 'off',
    screenshot: 'off',
    video: 'off',
  },
  projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'] } }],
})
