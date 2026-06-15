import { afterEach, describe, expect, it, vi } from 'vitest'
import { Redacted } from 'effect'
import { dashboardSourceMode, databaseUrl, isDashboardReadOnly } from './env'

afterEach(() => {
  vi.unstubAllEnvs()
})

const clearEnv = (): void => {
  vi.stubEnv('QFFECT_DASHBOARD_POSTGRES_URL', undefined)
  vi.stubEnv('QFFECT_DASHBOARD_READONLY', undefined)
  vi.stubEnv('VITE_QFFECT_DASHBOARD_READONLY', undefined)
  vi.stubEnv('QFFECT_DASHBOARD_SOURCE', undefined)
}

describe('isDashboardReadOnly', () => {
  it('defaults to false when no read-only flag is set', () => {
    clearEnv()
    expect(isDashboardReadOnly()).toBe(false)
  })

  it('reads the QFFECT_DASHBOARD_READONLY flag', () => {
    clearEnv()
    vi.stubEnv('QFFECT_DASHBOARD_READONLY', 'true')
    expect(isDashboardReadOnly()).toBe(true)
  })

  it('falls back to the VITE_ prefixed flag', () => {
    clearEnv()
    vi.stubEnv('VITE_QFFECT_DASHBOARD_READONLY', 'true')
    expect(isDashboardReadOnly()).toBe(true)
  })
})

describe('dashboardSourceMode', () => {
  it('is demo when nothing selects postgres', () => {
    clearEnv()
    expect(dashboardSourceMode()).toBe('demo')
  })

  it('is postgres when explicitly requested', () => {
    clearEnv()
    vi.stubEnv('QFFECT_DASHBOARD_SOURCE', 'postgres')
    expect(dashboardSourceMode()).toBe('postgres')
  })

  it('is postgres when QFFECT_DASHBOARD_POSTGRES_URL is present', () => {
    clearEnv()
    vi.stubEnv('QFFECT_DASHBOARD_POSTGRES_URL', 'postgres://qffect:qffect@localhost:5432/qffect')
    expect(dashboardSourceMode()).toBe('postgres')
  })
})

describe('databaseUrl', () => {
  it('returns the redacted connection string when valid', () => {
    clearEnv()
    vi.stubEnv('QFFECT_DASHBOARD_POSTGRES_URL', 'postgresql://qffect:secret@localhost:5432/qffect')
    const url = databaseUrl()
    expect(Redacted.value(url)).toBe('postgresql://qffect:secret@localhost:5432/qffect')
    expect(String(url)).not.toContain('secret')
  })

  it('throws when QFFECT_DASHBOARD_POSTGRES_URL is missing', () => {
    clearEnv()
    expect(() => databaseUrl()).toThrow('QFFECT_DASHBOARD_POSTGRES_URL')
  })

  it('throws when QFFECT_DASHBOARD_POSTGRES_URL is not a postgres URL', () => {
    clearEnv()
    vi.stubEnv('QFFECT_DASHBOARD_POSTGRES_URL', 'http://example.com')
    expect(() => databaseUrl()).toThrow('QFFECT_DASHBOARD_POSTGRES_URL')
  })
})
