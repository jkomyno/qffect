import { tanstackStart } from '@tanstack/react-start/plugin/vite'
import viteReact from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

export default defineConfig({
  server: {
    host: 'localhost',
    port: 3010,
  },
  plugins: [
    tanstackStart(),
    // TanStack Start's Vite plugin must run before React's plugin.
    viteReact(),
  ],
})
