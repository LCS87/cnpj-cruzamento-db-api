import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// Em desenvolvimento, o `npm run dev` (porta 5173) encaminha as chamadas
// para o FastAPI local em :8000. Em produção o build vai para frontend/dist
// e é servido pelo próprio FastAPI.
export default defineConfig({
  plugins: [react()],
  build: { outDir: 'dist' },
  server: {
    proxy: {
      '/v1': 'http://localhost:8000',
      '/metrics': 'http://localhost:8000',
    },
  },
})
