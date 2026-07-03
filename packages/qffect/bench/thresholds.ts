import { Effect } from 'effect'

/**
 * Benchmark thresholds are local smoke bounds calibrated on a developer
 * machine with generous 2-3x headroom. They catch gross regressions; they are
 * not portable performance guarantees.
 */
const assertElapsed = (label: string, maxMillis: number, elapsedMillis: number): void => {
  if (elapsedMillis > maxMillis) {
    throw new Error(`${label} exceeded benchmark threshold: ${elapsedMillis.toFixed(2)}ms > ${maxMillis.toFixed(2)}ms`)
  }
}

export const withBenchThreshold = <A, E, R>(
  label: string,
  maxMillis: number,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.gen(function* () {
    const startedAt = performance.now()
    const result = yield* effect
    assertElapsed(label, maxMillis, performance.now() - startedAt)
    return result
  })

export const withBenchPromiseThreshold = async <A>(
  label: string,
  maxMillis: number,
  run: () => Promise<A>,
): Promise<A> => {
  const startedAt = performance.now()
  const result = await run()
  assertElapsed(label, maxMillis, performance.now() - startedAt)
  return result
}
