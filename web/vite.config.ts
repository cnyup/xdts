import { fileURLToPath } from 'node:url'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'
import { defineConfig } from 'vite'

const output = fileURLToPath(new URL('../resource/web/', import.meta.url))

export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: { outDir: output, emptyOutDir: true },
  server: { proxy: { '/api': 'http://127.0.0.1:8080' } },
})
