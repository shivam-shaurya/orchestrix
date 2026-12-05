import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In development the console talks to an orchestrator on localhost:8080 through Vite's proxy, so
// the browser sees one origin (as it does behind nginx in Compose) and no CORS is needed.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": "http://localhost:8080",
      "/openapi.yaml": "http://localhost:8080",
      "/actuator": "http://localhost:8080",
    },
  },
});
