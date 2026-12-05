export default {
  worker: {
    name: "argus-edge-cache",
    compatibilityDate: "2026-12-05",
    entrypoint: "./src/index.js",
    workersDev: true,
    cache: {
      enabled: true,
    },
  },
};
