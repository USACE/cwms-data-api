import { cwd } from "node:process";
import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { storybookTest } from "@storybook/addon-vitest/vitest-plugin";
import { playwright } from "@vitest/browser-playwright";

const dirname = path.dirname(fileURLToPath(import.meta.url));

// https://vitejs.dev/config/
export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, cwd(), "");
  const cdaApiRoot =
    env.VITE_CDA_API_ROOT || env.CDA_API_ROOT || "http://localhost:8081";
  return {
    base: "./",
    plugins: [react()],
    optimizeDeps: {
      include: ["react-dom/client", "react-router-dom"],
    },
    test: {
      projects: [
        {
          extends: true,
          plugins: [
            storybookTest({
              configDir: path.join(dirname, ".storybook"),
            }),
          ],
          test: {
            name: "storybook",
            browser: {
              enabled: true,
              headless: true,
              provider: playwright({}),
              instances: [{ browser: "chromium" }],
            },
          },
        },
      ],
    },
    server: {
      proxy: {
        "^/.*cwms-data/(?!$|swagger-ui(?:/|$)|data-query(?:/|$)|regexp(?:/|$)|filter-expressions(?:/|$)|timestamps(?:/|$)|users(?:/|$)|user-lists(?:/|$)|user-roles(?:/|$)|api-keys(?:/|$)|legacy-format(?:/|$)|location-search(?:/|$)|assets/|src/|node_modules/|@).*":
          {
            target: cdaApiRoot,
            changeOrigin: true,
            secure: false,
            prependPath: true,

            configure: (proxy) => {
              proxy.on("proxyReq", (proxyReq, req) => {
                console.log(`Proxy Req ${proxyReq.path}, request ${req.url}`);
              });
            },
          },
        "^/(auth|CWMSLogin|cwms-data/(?!$|swagger-ui(?:/|$)|data-query(?:/|$)|regexp(?:/|$)|filter-expressions(?:/|$)|timestamps(?:/|$)|users(?:/|$)|user-lists(?:/|$)|user-roles(?:/|$)|api-keys(?:/|$)|legacy-format(?:/|$)|location-search(?:/|$)|assets/|src/|node_modules/|@).*)":
          {
            target: cdaApiRoot,
            changeOrigin: true,
            secure: false,
          },
      },
    },
    experimental: {
      renderBuiltUrl(filename, { hostType }) {
        if (hostType === "js" || hostType === "css") {
          return { runtime: `window.__toCdnUrl(${JSON.stringify(filename)})` };
        } else {
          return { relative: true };
        }
      },
    },
  };
});
