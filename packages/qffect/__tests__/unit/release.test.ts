import { describe, it } from '@effect/vitest'
import { Effect } from 'effect'
import { QffectStorageMemory } from 'src/memory'
import {
  expiredUnstolenReleaseRequeuesWithoutConsumingAttempt,
  releaseHonorsRuntimeProvidedDueTime,
} from '../release-contract'

describe('QffectStorageMemory release', () => {
  it.effect('uses runtime-provided release due time', () =>
    releaseHonorsRuntimeProvidedDueTime.pipe(Effect.provide(QffectStorageMemory)),
  )

  it.effect('releases an expired but unstolen claim without consuming an attempt', () =>
    expiredUnstolenReleaseRequeuesWithoutConsumingAttempt.pipe(Effect.provide(QffectStorageMemory)),
  )
})
