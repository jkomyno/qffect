import { Context, DateTime, Effect } from 'effect'
import { ulid } from 'uniku/ulid'

/** Identifier assigned to a job when it is enqueued. */
export type JobId = string

/**
 * Builds a `JobId` when a job is enqueued. Time-aware generators read the
 * Effect clock inside this Effect instead of receiving a timestamp argument.
 */
export type MakeJobId = () => Effect.Effect<JobId>

/**
 * ID generation strategy for enqueued jobs. This reference defaults to a ULID
 * derived from the current Effect clock; override it with
 * `Layer.succeed(QffectIdGenerator, fn)` or
 * `Effect.provideService(QffectIdGenerator, fn)`. Reading it never adds a
 * requirement: the default travels with the reference itself.
 *
 * The default thunk only constructs the generator function. The clock read
 * happens inside the returned Effect each time the generator is invoked.
 */
export const QffectIdGenerator: Context.Reference<MakeJobId> = Context.Reference<MakeJobId>('qffect/IdGenerator', {
  defaultValue: () =>
    Effect.fn('QffectIdGenerator.make')(function* () {
      const now = yield* DateTime.now
      return ulid({ msecs: DateTime.toEpochMillis(now) })
    }),
})
