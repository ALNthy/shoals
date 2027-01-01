import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

// 开发：Vite 把 /api（含 SSE）代理到本地 `btd serve`；生产由 `btd serve` 直接托管 web/dist。
export default defineConfig({
  plugins: [vue()],
  server: {
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:3030',
        changeOrigin: false,
      },
    },
  },
})
