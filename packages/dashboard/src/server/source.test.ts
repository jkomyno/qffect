import { afterEach, describe, expect, it, vi } from 'vitest'
import { dashboardSource } from './source'

afterEach(() => {
  vi.unstubAllEnvs()
})

describe('dashboard source policy', () => {
  it('enforces read-only mode at the server source boundary', async () => {
    vi.stubEnv('QFFECT_DASHBOARD_READONLY', 'true')
    vi.stubEnv('QFFECT_DASHBOARD_SOURCE', 'demo')

    const before = await dashboardSource().readSnapshot()
    const result = await dashboardSource().pauseQueue('ingest')
    const after = result.snapshot

    expect(result.ok).toBe(false)
    expect(result.message).toContain('read-only')
    expect(before.pausedQueues).toEqual(after.pausedQueues)
    expect(after.ops.readOnly).toBe(true)
    expect(after.ops.capabilities.pauseResume).toBe(false)
  })
})
