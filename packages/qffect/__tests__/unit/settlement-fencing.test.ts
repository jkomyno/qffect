import { describe, it } from '@effect/vitest'
import { Effect } from 'effect'
import { QffectStorageMemory } from 'src/memory'
import {
  expiredLivenessWritesStayStaleWhenUnstolen,
  lateSettlementAppliesWhenUnstolen,
  stolenSettlementStaysStale,
} from '../settlement-fencing-contract'

describe('QffectStorageMemory settlement fencing', () => {
  it.effect('settles expired but unstolen claims by owner token', () =>
    lateSettlementAppliesWhenUnstolen.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('keeps old-owner settlement stale after a reclaim rotates the token', () =>
    stolenSettlementStaysStale.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('keeps heartbeat and progress lease-conditional after expiry', () =>
    expiredLivenessWritesStayStaleWhenUnstolen.pipe(Effect.provide(QffectStorageMemory)),
  )
})
