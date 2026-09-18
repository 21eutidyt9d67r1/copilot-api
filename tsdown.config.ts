import { defineConfig } from "tsdown"

export default defineConfig({
  entry: ["src/main.ts", "src/responses-payload-worker.ts"],

  format: ["esm"],
  target: "es2022",
  platform: "node",

  sourcemap: true,
  clean: true,
  fixedExtension: false,
  nodeProtocol: false,

  env: {
    NODE_ENV: "production",
  },
})
