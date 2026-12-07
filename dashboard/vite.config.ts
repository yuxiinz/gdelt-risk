import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

/**
 * Build into serving/static so uvicorn can serve the SPA without Node.
 * Dev proxies /api (including SSE /api/stream) to the FastAPI process.
 */
export default defineConfig({
  plugins: [react()],
  base: "/static/",
  build: {
    outDir: "../serving/static",
    emptyOutDir: true,
  },
  server: {
    proxy: {
      "/api": {
        target: "http://127.0.0.1:8000",
        changeOrigin: true,
      },
    },
  },
});
