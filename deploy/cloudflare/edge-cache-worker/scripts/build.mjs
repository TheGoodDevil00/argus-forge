import { cpSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = dirname(fileURLToPath(import.meta.url));
const rootDir = dirname(__dirname);
const cfOutDir = join(rootDir, ".cloudflare", "output", "v0");
const workerDir = join(cfOutDir, "workers", "default");
const bundleDir = join(workerDir, "bundle");

rmSync(join(rootDir, ".cloudflare"), { recursive: true, force: true });
mkdirSync(bundleDir, { recursive: true });

cpSync(join(rootDir, "src", "index.js"), join(bundleDir, "index.js"));

writeFileSync(
  join(cfOutDir, "config.json"),
  JSON.stringify({ buildContext: { isPreview: false } }, null, 2) + "\n",
  "utf8"
);

writeFileSync(
  join(workerDir, "worker.config.json"),
  JSON.stringify(
    {
      name: "argus-edge-cache",
      compatibilityDate: "2026-12-05",
      workersDev: true,
      cache: {
        enabled: true,
      },
      manifest: {
        type: "complete",
        mainModule: "index.js",
        modules: {
          "index.js": { type: "esm" },
        },
      },
    },
    null,
    2
  ) + "\n",
  "utf8"
);

console.log(`Built Cloudflare Workers Cache output at ${cfOutDir}`);
