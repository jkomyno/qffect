import { assert, describe, it } from '@effect/vitest'
import { assertTrue } from '@effect/vitest/utils'
import { Duration, Effect, Random } from 'effect'
import { computeRetryDelay, findRetryPolicyIssue, resolveRetryPolicy } from 'src/retry'
import type { ResolvedRetryPolicy } from 'src/retry'

const delayFor = (policy: ResolvedRetryPolicy, failedAttempt: number) =>
  Effect.map(computeRetryDelay(policy, failedAttempt), Duration.toMillis)

describe('retry policy resolution', () => {
  it('normalizes durations to millis and applies strategy defaults', () => {
    assert.deepStrictEqual(resolveRetryPolicy({ attempts: 3 }), { attempts: 3 })
    assert.deepStrictEqual(resolveRetryPolicy({ attempts: 3, backoff: { strategy: 'fixed', delay: '10 seconds' } }), {
      attempts: 3,
      backoff: { strategy: 'fixed', delayMillis: 10_000, jitter: false },
    })
    assert.deepStrictEqual(
      resolveRetryPolicy({ attempts: 3, backoff: { strategy: 'exponential', baseDelay: '1 second' } }),
      {
        attempts: 3,
        backoff: { strategy: 'exponential', baseDelayMillis: 1_000, factor: 2, jitter: false },
      },
    )
    assert.deepStrictEqual(
      resolveRetryPolicy({
        attempts: 3,
        backoff: { strategy: 'exponential', baseDelay: 250, factor: 1.5, maxDelay: '1 minute', jitter: true },
      }),
      {
        attempts: 3,
        backoff: { strategy: 'exponential', baseDelayMillis: 250, factor: 1.5, maxDelayMillis: 60_000, jitter: true },
      },
    )
  })

  it('names the offending field when a policy violates its strategy invariants', () => {
    assert.strictEqual(findRetryPolicyIssue({ attempts: 0 }), 'attempts must be a positive integer, got 0')
    assert.strictEqual(findRetryPolicyIssue({ attempts: 1.5 }), 'attempts must be a positive integer, got 1.5')
    assert.strictEqual(
      findRetryPolicyIssue({ attempts: 2, backoff: { strategy: 'fixed', delay: -1 } }),
      'backoff.delay must not be negative',
    )
    assert.strictEqual(
      findRetryPolicyIssue({ attempts: 2, backoff: { strategy: 'exponential', baseDelay: 0 } }),
      'backoff.baseDelay must be greater than zero',
    )
    assert.strictEqual(
      findRetryPolicyIssue({
        attempts: 2,
        backoff: { strategy: 'exponential', baseDelay: '1 second', factor: -2 },
      }),
      'backoff.factor must be a finite number greater than zero, got -2',
    )
    assert.strictEqual(
      findRetryPolicyIssue({
        attempts: 2,
        backoff: { strategy: 'exponential', baseDelay: '1 second', maxDelay: '1 millis' },
      }),
      'backoff.maxDelay must not be less than baseDelay',
    )
    assert.isUndefined(
      findRetryPolicyIssue({
        attempts: 2,
        backoff: { strategy: 'exponential', baseDelay: '1 second', maxDelay: '1 second' },
      }),
    )
    // Zero is meaningful for a fixed delay: retry immediately.
    assert.isUndefined(findRetryPolicyIssue({ attempts: 2, backoff: { strategy: 'fixed', delay: 0 } }))
  })
})

describe('retry delay computation', () => {
  it.effect('retries immediately when the snapshot has no backoff', () =>
    Effect.gen(function* () {
      assert.strictEqual(yield* delayFor({ attempts: 3 }, 1), 0)
      assert.strictEqual(yield* delayFor({ attempts: 3 }, 2), 0)
    }),
  )

  it.effect('waits the same fixed delay before each retry', () =>
    Effect.gen(function* () {
      const policy: ResolvedRetryPolicy = {
        attempts: 4,
        backoff: { strategy: 'fixed', delayMillis: 5_000, jitter: false },
      }
      assert.strictEqual(yield* delayFor(policy, 1), 5_000)
      assert.strictEqual(yield* delayFor(policy, 3), 5_000)
    }),
  )

  it.effect('grows exponential delays from the attempt that just failed and caps them at maxDelay', () =>
    Effect.gen(function* () {
      const policy: ResolvedRetryPolicy = {
        attempts: 10,
        backoff: { strategy: 'exponential', baseDelayMillis: 1_000, factor: 2, maxDelayMillis: 6_000, jitter: false },
      }
      assert.strictEqual(yield* delayFor(policy, 1), 1_000)
      assert.strictEqual(yield* delayFor(policy, 2), 2_000)
      assert.strictEqual(yield* delayFor(policy, 3), 4_000)
      assert.strictEqual(yield* delayFor(policy, 4), 6_000)
      assert.strictEqual(yield* delayFor(policy, 9), 6_000)
    }),
  )

  it.effect('keeps uncapped exponential growth finite and representable as a timestamp', () =>
    Effect.gen(function* () {
      const policy: ResolvedRetryPolicy = {
        attempts: 10_000,
        backoff: { strategy: 'exponential', baseDelayMillis: 1_000, factor: 10, jitter: false },
      }
      // 1000 * 10^9999 overflows IEEE doubles to Infinity; the computation
      // must saturate at a finite bound a `DateTime` can still represent.
      const saturated = yield* delayFor(policy, 10_000)
      assertTrue(Number.isFinite(saturated))
      assert.isAtMost(saturated, 4_320_000_000_000_000)
      // Saturation preserves monotonicity: earlier attempts are never longer.
      assert.isAtMost(yield* delayFor(policy, 100), saturated)
    }),
  )

  it.effect('draws jitter from the Random service, bounded and proportional', () =>
    Effect.gen(function* () {
      const policy: ResolvedRetryPolicy = {
        attempts: 2,
        backoff: { strategy: 'fixed', delayMillis: 100_000, jitter: true },
      }
      for (let draw = 0; draw < 20; draw += 1) {
        const jittered = yield* delayFor(policy, 1)
        assert.isAtLeast(jittered, 80_000)
        assert.isBelow(jittered, 120_000)
        assert.strictEqual(jittered, Math.round(jittered))
      }
      // The same seed reproduces the same sequence: jitter is the Random
      // service's, not ambient `Math.random` state.
      const first = yield* delayFor(policy, 1).pipe(Random.withSeed('qffect-retry'))
      const second = yield* delayFor(policy, 1).pipe(Random.withSeed('qffect-retry'))
      assert.strictEqual(first, second)
    }),
  )
})
