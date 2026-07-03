import { describe, expect, it } from 'vitest'
import { isControlDisabled } from './control-panel'

describe('control pending state', () => {
  it('disables every mutating control in read-only mode', () => {
    expect(isControlDisabled({ readOnly: true, pending: undefined })).toBe(true)
    expect(isControlDisabled({ readOnly: true, pending: 'pause:ingest' })).toBe(true)
  })

  it('disables every control while an operation is pending', () => {
    expect(isControlDisabled({ readOnly: false, pending: 'pause:ingest' })).toBe(true)
    expect(isControlDisabled({ readOnly: false, pending: 'resume:ingest' })).toBe(true)
  })

  it('keeps controls enabled when no operation is pending', () => {
    expect(isControlDisabled({ readOnly: false, pending: undefined })).toBe(false)
  })

  it('disables unavailable source capabilities', () => {
    expect(isControlDisabled({ readOnly: false, pending: undefined }, false)).toBe(true)
  })
})
