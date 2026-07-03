import { vi } from 'vitest'

// Tests must be hermetic: `Qffect.layer` resolves `QFFECT_*` deployment
// variables through the ambient `ConfigProvider`, so values set on a
// developer or CI machine would otherwise leak into assertions (or fail
// layer construction outright). Stubbing with `undefined` removes the
// variable for the whole run; the allowlist below names the deliberate
// environment inputs (the integration/bench database URLs and the bench
// threshold multiplier) that must survive.
const deliberateEnvironmentInputs = new Set([
  'QFFECT_POSTGRES_TEST_DATABASE_URL',
  'QFFECT_POSTGRES_BENCH_DATABASE_URL',
  'QFFECT_BENCH_THRESHOLD_SCALE',
])

for (const name of Object.keys(process.env)) {
  if (name.startsWith('QFFECT_') && !deliberateEnvironmentInputs.has(name)) {
    vi.stubEnv(name, undefined)
  }
}
