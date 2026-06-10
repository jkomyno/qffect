import { Context, DateTime, Effect, Layer } from 'effect'
import { ulid } from 'uniku/ulid'

/** Identifier assigned to a job when it is enqueued. */
export type JobId = string

/**
 * Builds a `JobId` when a job is enqueued. Time-aware generators read the
 * Effect clock inside this Effect instead of receiving a timestamp argument.
 */
export type MakeJobId = () => Effect.Effect<JobId>

/**
 * ID generation strategy for enqueued jobs. Defaults to a ULID derived from the
 * current Effect clock; override it with `Layer.succeed(QffectIdGenerator, fn)`
 * or `Effect.provideService(QffectIdGenerator, fn)`.
 */
export class QffectIdGenerator extends Context.Service<QffectIdGenerator, MakeJobId>()('qffect/IdGenerator') {
  static readonly layer: Layer.Layer<QffectIdGenerator> = Layer.effect(
    QffectIdGenerator,
    Effect.sync(() =>
      QffectIdGenerator.of(
        Effect.fn('QffectIdGenerator.make')(function* () {
          const now = yield* DateTime.now
          return ulid({ msecs: DateTime.toEpochMillis(now) })
        }),
      ),
    ),
  )
}
