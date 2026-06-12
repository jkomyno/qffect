import { defineConfig } from 'vitest/config'
import { baseTestConfig, srcAlias } from '../../vitest.config.base'

export default defineConfig({
  resolve: {
    alias: srcAlias(import.meta.url),
  },
  test: {
    ...baseTestConfig,
    name: 'integration',
    include: ['__tests__/integration/**/*.test.ts'],
    setupFiles: ['__tests__/setup-policy-env.ts'],
    // Integration files share one PostgreSQL database, and the migration
    // suite drops and recreates the schema, so files must not interleave.
    fileParallelism: false,
  },
})
