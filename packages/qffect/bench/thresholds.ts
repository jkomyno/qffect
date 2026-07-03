import { Effect } from 'effect'

/**
 * Benchmark thresholds are local smoke bounds calibrated on a developer
 * machine with generous 2-3x headroom. They catch gross regressions; they are
 * not portable performance guarantees.
 *
 * `QFFECT_BENCH_THRESHOLD_SCALE` multiplies every bound before comparison so
 * slower hardware (shared CI runners) can reuse the same bounds. It must be a
 * positive finite number; anything else throws at load instead of silently
 * disabling the guardrail.
 */
const readThresholdScale = (): number => {
  const raw = process.env['QFFECT_BENCH_THRESHOLD_SCALE']
  if (raw === undefined || raw === '') {
    return 1
  }
  const scale = Number(raw)
  if (!Number.isFinite(scale) || scale <= 0) {
    throw new Error(`QFFECT_BENCH_THRESHOLD_SCALE must be a positive finite number, got ${JSON.stringify(raw)}`)
  }
  return scale
}

const thresholdScale = readThresholdScale()

const assertElapsed = (label: string, maxMillis: number, elapsedMillis: number): void => {
  const scaledMaxMillis = maxMillis * thresholdScale
  if (elapsedMillis > scaledMaxMillis) {
    const scaleNote =
      thresholdScale === 1 ? '' : ` (base ${maxMillis.toFixed(2)}ms x QFFECT_BENCH_THRESHOLD_SCALE ${thresholdScale})`
    throw new Error(
      `${label} exceeded benchmark threshold: ${elapsedMillis.toFixed(2)}ms > ${scaledMaxMillis.toFixed(2)}ms${scaleNote}`,
    )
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
