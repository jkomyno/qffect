import { examplesTestConfig } from './vitest.shared'

// Live smoke tests reach the public internet (arxiv.org). They are excluded
// from the default test run and execute via `pnpm test:live`, scheduled
// nightly in CI; a failure there signals upstream drift without blocking PRs.
export default examplesTestConfig('live', ['__tests__/live/**/*.test.ts'])
