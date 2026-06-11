import { vi } from 'vitest'

// Tests must be hermetic: `Qffect.layer` resolves `QFFECT_*` deployment
// variables through the ambient `ConfigProvider`, so values set on a
// developer or CI machine would otherwise leak into assertions (or fail
// layer construction outright). Stubbing with `undefined` removes the
// variable for the whole run; the integration database URL is the one
// deliberate environment input and is preserved.
for (const name of Object.keys(process.env)) {
  if (name.startsWith('QFFECT_') && name !== 'QFFECT_POSTGRES_TEST_DATABASE_URL') {
    vi.stubEnv(name, undefined)
  }
}
