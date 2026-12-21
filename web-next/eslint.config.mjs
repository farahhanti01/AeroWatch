import { defineConfig, globalIgnores } from "eslint/config";
import nextVitals from "eslint-config-next/core-web-vitals";
import nextTS from "eslint-config-next/typescript";
export default defineConfig([...nextVitals,...nextTS,globalIgnores([".next/**","next-env.d.ts",".gx-venv/**",".data-venv/**"]),{rules:{"@typescript-eslint/no-explicit-any":"off","react-hooks/set-state-in-effect":"off"}}]);
