import { defaultServerConditions } from 'vite'
import { defineConfig } from 'vitest/config'
import type { ViteUserConfig } from 'vitest/config'
import { baseTestConfig, srcAlias } from '../../vitest.config.base'

/**
 * Shared shape for the examples test projects (unit, integration, live).
 *
 * Resolves workspace packages (`qffect`, `qffect/memory`) to their TypeScript
 * sources through the same custom export condition that tsconfig
 * `customConditions` uses, so tests never depend on potentially stale `build/`
 * artifacts. Vitest resolves test imports through Vite's SSR pipeline
 * (top-level `resolve.conditions` only affects the client environment), and
 * custom conditions replace the defaults, so the defaults are spread back in.
 */
export const examplesTestConfig = (name: string, include: ReadonlyArray<string>): ViteUserConfig =>
  defineConfig({
    resolve: {
      alias: srcAlias(import.meta.url),
    },
    ssr: {
      resolve: {
        conditions: ['qffect/source', ...defaultServerConditions],
      },
    },
    test: {
      ...baseTestConfig,
      name,
      include: [...include],
    },
  })
