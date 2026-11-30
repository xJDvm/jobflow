import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

/** Address of the API server started by `npm run dev` or `@jobflow/server`. */
const API_TARGET = "http://127.0.0.1:8787";
/** Dev and preview servers bind to loopback only (design §6). */
const HOST = "127.0.0.1";

export default defineConfig({
  plugins: [react()],
  server: {
    host: HOST,
    proxy: { "/api": { target: API_TARGET } },
  },
  preview: {
    host: HOST,
    proxy: { "/api": { target: API_TARGET } },
  },
});
