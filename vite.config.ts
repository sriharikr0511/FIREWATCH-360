import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
export default defineConfig({
  plugins: [react()],
  server: { port: 8899, strictPort: true },
  preview: { port: 8899, strictPort: true },
  build: {
    rollupOptions: {
      output: {
        manualChunks: {
          charts: ['recharts'],
          maps: ['leaflet', 'react-leaflet', 'react-leaflet-cluster'],
          icons: ['lucide-react'],
        },
      },
    },
  },
})
