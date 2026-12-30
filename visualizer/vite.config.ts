import { defineConfig } from 'vite'

export default defineConfig({
  server: {
    host: '127.0.0.1',
    cors: false,
    proxy: { '^/v1/(trace|chat/completions)$': 'http://127.0.0.1:8080' },
  },
})
