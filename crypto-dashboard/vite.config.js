import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// https://vite.dev/config/
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:8000', // Đảm bảo đúng port backend Python đang chạy
        changeOrigin: true,
        // Nếu backend KHÔNG có chữ /api ở đầu route thì mới mở rewrite bên dưới:
        // rewrite: (path) => path.replace(/^\/api/, '')
      }
    }
  }
})
