import * as Pg from '@effect/sql-pg/PgClient'
import { DateTime, Effect, Redacted } from 'effect'

const requiredEnv = (name) => {
  const value = process.env[name]
  if (value === undefined) {
    throw new Error(`${name} is required`)
  }
  return value
}

const databaseUrl = requiredEnv('QFFECT_CRASH_DATABASE_URL')
const jobId = requiredEnv('QFFECT_CRASH_JOB_ID')
const workerId = requiredEnv('QFFECT_CRASH_WORKER_ID')
const leaseToken = requiredEnv('QFFECT_CRASH_LEASE_TOKEN')

const program = Effect.gen(function* () {
  const pg = yield* Pg.PgClient
  const now = yield* DateTime.now
  const leaseExpiresAt = DateTime.addDuration(now, '30 seconds')
  const leaseExpiresAtDate = DateTime.toDateUtc(leaseExpiresAt)
  const rows = yield* pg`
    update qffect_jobs
    set state = 'running',
      worker_id = ${workerId},
      lease_token = ${leaseToken},
      lease_expires_at = ${leaseExpiresAtDate},
      last_heartbeat_at = ${DateTime.toDateUtc(now)}
    where job_id = ${jobId}
      and state = 'queued'
    returning lease_expires_at
  `
  if (rows.length !== 1) {
    throw new Error(`expected to claim one queued job, got ${rows.length}`)
  }
  console.log(JSON.stringify({ type: 'claimed', leaseExpiresAt: leaseExpiresAtDate.toISOString() }))
})

Effect.runPromise(program.pipe(Effect.provide(Pg.layer({ url: Redacted.make(databaseUrl) })))).then(
  () => setInterval(() => {}, 1_000),
  (error) => {
    console.error(error)
    process.exit(1)
  },
)
