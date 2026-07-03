import { defaultServerConditions } from 'vite'
import { defineConfig } from 'vitest/config'

export default defineConfig({
  // Resolve the workspace `qffect` package to its TypeScript sources through the
  // same custom export condition the examples tests use, so dashboard tests never
  // depend on potentially stale `build/` artifacts. Vitest resolves test imports
  // through Vite's SSR pipeline, and custom conditions replace the defaults, so
  // the defaults are spread back in.
  ssr: {
    resolve: {
      conditions: ['qffect/source', ...defaultServerConditions],
    },
  },
  test: {
    include: ['__tests__/**/*.test.{ts,tsx}', 'src/**/*.test.{ts,tsx}'],
  },
})
