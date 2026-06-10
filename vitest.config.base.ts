import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitest/config'

/**
 * Shared vitest configuration defaults.
 * Packages should import and spread these into their project definitions.
 */
export const baseTestConfig = {
  environment: 'node',
  globals: true,
} as const

/**
 * Map `src/...` import specifiers to the package's own `src/` directory, mirroring the
 * `paths` mapping in the shared tsconfig, so tests avoid long relative imports.
 * Pass the package vitest config's `import.meta.url`.
 */
export const srcAlias = (configUrl: string): { src: string } => ({
  src: fileURLToPath(new URL('./src', configUrl)),
})

export default defineConfig({
  test: {
    ...baseTestConfig,
    include: ['__tests__/**/*.test.ts'],
    exclude: ['**/node_modules/**', '**/build/**', '**/dist/**'],
  },
})
