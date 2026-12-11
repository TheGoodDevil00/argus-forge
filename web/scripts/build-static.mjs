import { cpSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = dirname(fileURLToPath(import.meta.url));
const webRoot = dirname(__dirname);
const distDir = join(webRoot, "dist");
const cfOutDir = join(webRoot, ".cloudflare", "output", "v0");
const cfWorkerDir = join(cfOutDir, "workers", "default");
const cfAssetsDir = join(cfWorkerDir, "assets");
const cfBundleDir = join(cfWorkerDir, "bundle");

rmSync(distDir, { recursive: true, force: true });
rmSync(join(webRoot, ".cloudflare"), { recursive: true, force: true });
mkdirSync(distDir, { recursive: true });
mkdirSync(cfAssetsDir, { recursive: true });
mkdirSync(cfBundleDir, { recursive: true });

const configPath = join(webRoot, "config.json");
const config = JSON.parse(readFileSync(configPath, "utf8"));
const apiBaseOverride = (process.env.ARGUS_API_BASE_URL || "").trim();
if (apiBaseOverride) config.apiBaseUrl = apiBaseOverride;
const configJson = JSON.stringify(config, null, 2) + "\n";

const headers = `/assets/*
  Cache-Control: public, max-age=3600, stale-while-revalidate=86400

/index.html
  Cache-Control: public, max-age=60, must-revalidate

/tenancy.html
  Cache-Control: public, max-age=60, must-revalidate

/config.json
  Cache-Control: public, max-age=60, must-revalidate
`;

for (const targetDir of [distDir, cfAssetsDir]) {
  cpSync(join(webRoot, "index.html"), join(targetDir, "index.html"));
  cpSync(join(webRoot, "tenancy.html"), join(targetDir, "tenancy.html"));
  cpSync(join(webRoot, "assets"), join(targetDir, "assets"), { recursive: true });
  writeFileSync(join(targetDir, "config.json"), configJson, "utf8");
  writeFileSync(join(targetDir, "_headers"), headers, "utf8");
}

cpSync(join(webRoot, "worker.mjs"), join(cfBundleDir, "worker.mjs"));

const kvId = (process.env.TENANCY_KV_ID || "").trim();
const workerName = (process.env.CF_WORKER_NAME || "argus-forge-edge-console").trim();
const workerCfg = {
  name: workerName,
  compatibilityDate: "2026-12-01",
  workersDev: true,
  assets: {
    htmlHandling: "auto-trailing-slash",
    notFoundHandling: "single-page-application",
    runWorkerFirst: ["/api/tenancy/*"],
  },
  env: {
    ASSETS: { type: "assets" },
    TENANCY_KV: kvId ? { type: "kv", id: kvId } : { type: "kv" },
    INGEST_TOKEN: { type: "secret" },
  },
  manifest: {
    type: "complete",
    mainModule: "worker.mjs",
    modules: { "worker.mjs": { type: "esm" } },
  },
};

writeFileSync(join(cfOutDir, "config.json"), JSON.stringify({ buildContext: { isPreview: false } }, null, 2) + "\n", "utf8");
writeFileSync(join(cfWorkerDir, "worker.config.json"), JSON.stringify(workerCfg, null, 2) + "\n", "utf8");
console.log(`Built Cloudflare Worker + assets in ${cfOutDir} (kvId=${kvId || "unbound"})`);
