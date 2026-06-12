import { sql } from 'drizzle-orm'
import { index, integer, jsonb, pgTable, text, timestamp, uniqueIndex } from 'drizzle-orm/pg-core'

export const jobStates = ['queued', 'running', 'completed', 'failed'] as const

export const qffectJobs = pgTable(
  'qffect_jobs',
  {
    jobId: text('job_id').primaryKey(),
    jobName: text('job_name').notNull(),
    queueName: text('queue_name').notNull(),
    input: jsonb('input').notNull(),
    state: text('state', { enum: jobStates }).notNull(),
    attempt: integer('attempt').notNull(),
    maxAttempts: integer('max_attempts').notNull(),
    enqueuedAt: timestamp('enqueued_at', { withTimezone: true }).notNull(),
    runAt: timestamp('run_at', { withTimezone: true }).notNull(),
    completedAt: timestamp('completed_at', { withTimezone: true }),
    failedAt: timestamp('failed_at', { withTimezone: true }),
    idempotencyKey: text('idempotency_key'),
    failure: jsonb('failure'),
    workerId: text('worker_id'),
    leaseToken: text('lease_token'),
    leaseExpiresAt: timestamp('lease_expires_at', { withTimezone: true }),
    lastHeartbeatAt: timestamp('last_heartbeat_at', { withTimezone: true }),
  },
  (jobs) => [
    uniqueIndex('qffect_jobs_job_name_idempotency_key_unique')
      .on(jobs.jobName, jobs.idempotencyKey)
      .where(sql`${jobs.idempotencyKey} is not null`),
    index('qffect_jobs_claim_queue_due_idx').on(jobs.queueName, jobs.state, jobs.runAt, jobs.enqueuedAt),
    index('qffect_jobs_claim_lease_idx').on(jobs.queueName, jobs.state, jobs.leaseExpiresAt),
    index('qffect_jobs_completed_retention_idx')
      .on(jobs.completedAt, jobs.jobId)
      .where(sql`${jobs.state} = 'completed'`),
    index('qffect_jobs_failed_retention_idx')
      .on(jobs.failedAt, jobs.jobId)
      .where(sql`${jobs.state} = 'failed'`),
  ],
)

export const qffectSchemaMigrations = pgTable('qffect_schema_migrations', {
  version: integer('version').primaryKey(),
  checksum: text('checksum'),
  description: text('description'),
  appliedAt: timestamp('applied_at', { withTimezone: true }).notNull().defaultNow(),
})

/**
 * Brings the migration ledger itself to its current shape. Runs unconditionally
 * before the versioned steps, so it must stay idempotent: `create table` covers
 * fresh databases, the `alter table` statements upgrade ledgers created by
 * earlier qffect releases that predate the checksum and description columns.
 */
export const ledgerBootstrapStatements: readonly string[] = [
  `create table if not exists qffect_schema_migrations (
  version integer primary key,
  checksum text,
  description text,
  applied_at timestamp with time zone not null default now()
)`,
  `alter table qffect_schema_migrations add column if not exists checksum text`,
  `alter table qffect_schema_migrations add column if not exists description text`,
]

export interface PostgresMigrationStep {
  readonly version: number
  readonly description: string
  readonly statements: readonly string[]
}

/**
 * Versioned schema steps. Applied steps are immutable: once a version ships,
 * its statements must never change, because their checksum is recorded in the
 * ledger and re-verified on every startup. Schema changes get a new version.
 *
 * Every statement must also be safe to re-run (`if not exists`, or guarded):
 * the runner replays applied steps to heal relations lost out of band, and
 * operators re-apply exported artifacts for the same purpose.
 */
export const migrationSteps: readonly PostgresMigrationStep[] = [
  {
    version: 1,
    description: 'create the qffect_jobs table and its claim and idempotency indexes',
    statements: [
      `create table if not exists qffect_jobs (
  job_id text primary key,
  job_name text not null,
  queue_name text not null,
  input jsonb not null,
  state text not null check (state in ('queued', 'running', 'completed', 'failed')),
  attempt integer not null check (attempt >= 1),
  max_attempts integer not null check (max_attempts >= 1),
  enqueued_at timestamp with time zone not null,
  run_at timestamp with time zone not null,
  completed_at timestamp with time zone,
  failed_at timestamp with time zone,
  idempotency_key text,
  failure jsonb,
  worker_id text,
  lease_token text,
  lease_expires_at timestamp with time zone,
  last_heartbeat_at timestamp with time zone
)`,
      `create unique index if not exists qffect_jobs_job_name_idempotency_key_unique
  on qffect_jobs (job_name, idempotency_key)
  where idempotency_key is not null`,
      `create index if not exists qffect_jobs_claim_queue_due_idx
  on qffect_jobs (queue_name, state, run_at, enqueued_at)`,
      `create index if not exists qffect_jobs_claim_lease_idx
  on qffect_jobs (queue_name, state, lease_expires_at)`,
    ],
  },
  {
    version: 2,
    description: 'add partial retention indexes over terminal record timestamps',
    statements: [
      `create index if not exists qffect_jobs_completed_retention_idx
  on qffect_jobs (completed_at, job_id)
  where state = 'completed'`,
      `create index if not exists qffect_jobs_failed_retention_idx
  on qffect_jobs (failed_at, job_id)
  where state = 'failed'`,
    ],
  },
]

/**
 * Relations the adapter cannot operate without. Validation probes these with
 * `to_regclass` because the ledger alone cannot see a dropped table or index,
 * and idempotent enqueues rely on the partial unique index for `on conflict`.
 */
export const requiredRelations: readonly string[] = [
  'qffect_jobs',
  'qffect_jobs_job_name_idempotency_key_unique',
  'qffect_jobs_claim_queue_due_idx',
  'qffect_jobs_claim_lease_idx',
  'qffect_jobs_completed_retention_idx',
  'qffect_jobs_failed_retention_idx',
]

export const migrationLock = sql`
  select pg_advisory_xact_lock(746339, 0)
`
