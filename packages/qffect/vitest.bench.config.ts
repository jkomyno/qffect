import { defineConfig } from 'vitest/config'
import { baseTestConfig, srcAlias } from '../../vitest.config.base'

export default defineConfig({
  resolve: {
    alias: srcAlias(import.meta.url),
  },
  test: {
    ...baseTestConfig,
    name: 'bench',
    include: ['bench/**/*.bench.ts'],
    setupFiles: ['__tests__/setup-policy-env.ts'],
    benchmark: {
      include: ['bench/**/*.bench.ts'],
    },
  },
})
