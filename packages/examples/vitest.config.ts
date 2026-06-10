import { defaultServerConditions } from 'vite'
import { defineConfig } from 'vitest/config'
import { baseTestConfig, srcAlias } from '../../vitest.config.base'

export default defineConfig({
  resolve: {
    alias: srcAlias(import.meta.url),
  },
  ssr: {
    resolve: {
      // Resolve workspace packages (`qffect`, `qffect/memory`) to their TypeScript sources
      // through the same custom export condition that tsconfig `customConditions` uses, so
      // tests never depend on potentially stale `build/` artifacts. Vitest resolves test
      // imports through Vite's SSR pipeline (top-level `resolve.conditions` only affects the
      // client environment), and custom conditions replace the defaults, so the defaults are
      // spread back in.
      conditions: ['qffect/source', ...defaultServerConditions],
    },
  },
  test: {
    ...baseTestConfig,
    name: 'integration',
    include: ['__tests__/integration/**/*.test.ts'],
  },
})
