import { describe, expect, it } from 'vitest'
import { isControlDisabled } from './control-panel'

describe('control pending state', () => {
  it('disables every mutating control in read-only mode', () => {
    expect(isControlDisabled({ readOnly: true, pending: undefined }, 'pause:ingest')).toBe(true)
    expect(isControlDisabled({ readOnly: true, pending: 'pause:ingest' }, 'pause:ingest')).toBe(true)
  })

  it('keeps the active pending control enabled while disabling other controls', () => {
    expect(isControlDisabled({ readOnly: false, pending: 'pause:ingest' }, 'pause:ingest')).toBe(false)
    expect(isControlDisabled({ readOnly: false, pending: 'pause:ingest' }, 'resume:ingest')).toBe(true)
  })

  it('keeps controls enabled when no operation is pending', () => {
    expect(isControlDisabled({ readOnly: false, pending: undefined }, 'prune')).toBe(false)
  })

  it('disables unavailable source capabilities', () => {
    expect(isControlDisabled({ readOnly: false, pending: undefined }, 'prune', false)).toBe(true)
  })
})
