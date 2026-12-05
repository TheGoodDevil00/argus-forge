import { defineConfig } from "cf/config";

export default defineConfig({
  worker: {
    name: "argus-forge-edge-console",
    compatibilityDate: "2026-12-01",
    workersDev: true,
    assets: {
      htmlHandling: "auto-trailing-slash",
      notFoundHandling: "single-page-application",
    },
  },
});
