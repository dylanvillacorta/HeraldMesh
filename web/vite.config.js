import { defineConfig } from 'vite';
import { svelte } from '@sveltejs/vite-plugin-svelte';

export default defineConfig({
  plugins: [svelte()],
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    assetsInlineLimit: 0,
  },
  server: {
    port: 5173,
    proxy: {
      // P4: el nodo exige que Origin y Host coincidan; por defecto Vite solo cambia Host.
      '/api': { target: 'http://127.0.0.1:18081', changeOrigin: false },
    },
  },
});
