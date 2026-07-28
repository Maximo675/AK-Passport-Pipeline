import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// Bypass proxy for browser page navigation (Accept: text/html).
// Only forward fetch/XHR calls (API requests) to FastAPI.
const apiProxy = (target: string) => ({
  target,
  bypass(req: { headers: Record<string, string | undefined> }) {
    if (req.headers['accept']?.includes('text/html')) return req.url
    return null
  },
})

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/dashboard': apiProxy('http://127.0.0.1:8000'),
      '/pipeline':  apiProxy('http://127.0.0.1:8000'),
      '/health':    apiProxy('http://127.0.0.1:8000'),
    },
  },
})
