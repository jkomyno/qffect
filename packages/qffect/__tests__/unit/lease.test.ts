import { describe, it } from '@effect/vitest'
import { Effect } from 'effect'
import { QffectStorageMemory } from 'src/memory'
import {
  expiredLeaseReclaimConsumesAttemptsAndStopsAtMax,
  heartbeatExtensionBlocksReclaimUntilNewExpiry,
} from '../lease-contract'

describe('QffectStorageMemory leases', () => {
  it.effect('consumes attempts when reclaiming expired leases and stops at max attempts', () =>
    expiredLeaseReclaimConsumesAttemptsAndStopsAtMax.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('extends active leases with heartbeat, blocking reclaim until the new expiry', () =>
    heartbeatExtensionBlocksReclaimUntilNewExpiry.pipe(Effect.provide(QffectStorageMemory)),
  )
})
