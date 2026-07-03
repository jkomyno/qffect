import { sql } from 'drizzle-orm'
import { index, integer, jsonb, pgTable, text, timestamp, uniqueIndex } from 'drizzle-orm/pg-core'

export const jobStates = ['queued', 'running', 'completed', 'failed'] as const

/**
 * PostgreSQL two-key advisory locks use `(family, subject)`: the first key
 * separates unrelated qffect lock families, and the second key scopes the
 * subject inside that family. Families must not share a first key, otherwise a
 * queue-name hash can falsely contend with prune or migration work.
 */
export const advisoryLockKeys = {
  migration: 746339,
  claim: 746340,
  prune: 746341,
} as const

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
    // The baseline schema requires a retry-policy snapshot for every
    // non-terminal row; terminal rows may be null because they never retry.
    retryPolicy: jsonb('retry_policy'),
    // Baseline priority for records whose job or queue does not override it.
    priority: integer('priority').notNull().default(0),
    enqueuedAt: timestamp('enqueued_at', { withTimezone: true }).notNull(),
    runAt: timestamp('run_at', { withTimezone: true }).notNull(),
    completedAt: timestamp('completed_at', { withTimezone: true }),
    failedAt: timestamp('failed_at', { withTimezone: true }),
    idempotencyKey: text('idempotency_key'),
    failure: jsonb('failure'),
    progress: jsonb('progress'),
    progressUpdatedAt: timestamp('progress_updated_at', { withTimezone: true }),
    workerId: text('worker_id'),
    leaseToken: text('lease_token'),
    leaseExpiresAt: timestamp('lease_expires_at', { withTimezone: true }),
    lastHeartbeatAt: timestamp('last_heartbeat_at', { withTimezone: true }),
  },
  (jobs) => [
    uniqueIndex('qffect_jobs_job_name_idempotency_key_unique')
      .on(jobs.jobName, jobs.idempotencyKey)
      .where(sql`${jobs.idempotencyKey} is not null`),
    index('qffect_jobs_claim_queue_priority_due_idx').on(
      jobs.queueName,
      jobs.state,
      jobs.priority,
      jobs.runAt,
      jobs.enqueuedAt,
      jobs.jobId,
    ),
    // ADR-0027: serves the run-at-ordered aged phase of the claim, which the
    // priority-first index above cannot produce without a sort.
    index('qffect_jobs_claim_queue_age_idx').on(jobs.queueName, jobs.state, jobs.runAt, jobs.enqueuedAt, jobs.jobId),
    index('qffect_jobs_claim_lease_idx').on(jobs.queueName, jobs.state, jobs.leaseExpiresAt),
    index('qffect_jobs_completed_retention_idx')
      .on(jobs.completedAt, jobs.jobId)
      .where(sql`${jobs.state} = 'completed'`),
    index('qffect_jobs_failed_retention_idx')
      .on(jobs.failedAt, jobs.jobId)
      .where(sql`${jobs.state} = 'failed'`),
    // Serves admin inspectJobs ordering by newest enqueued job first.
    index('qffect_jobs_inspect_enqueued_idx').on(jobs.enqueuedAt.desc(), jobs.jobId.desc()),
  ],
)

/**
 * The queue-level control table (ADR-0028). Presence of a row means the queue
 * is paused; absence means active. At most one row per currently-paused queue,
 * usually zero — no backfill is needed because every existing queue is active,
 * which is exactly "no row".
 */
export const qffectQueues = pgTable('qffect_queues', {
  queueName: text('queue_name').primaryKey(),
  pausedAt: timestamp('paused_at', { withTimezone: true }).notNull(),
})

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
    description:
      'create the qffect baseline schema: job and queue-control tables, claim, idempotency, retention, and inspection indexes',
    statements: [
      `create table if not exists qffect_jobs (
  job_id text collate "C" primary key,
  job_name text not null,
  queue_name text collate "C" not null,
  input jsonb not null,
  state text not null check (state in ('queued', 'running', 'completed', 'failed')),
  attempt integer not null check (attempt >= 1),
  max_attempts integer not null check (max_attempts >= 1),
  retry_policy jsonb,
  constraint qffect_jobs_retry_policy_required check (state in ('completed', 'failed') or retry_policy is not null),
  priority integer not null default 0,
  enqueued_at timestamp with time zone not null,
  run_at timestamp with time zone not null,
  completed_at timestamp with time zone,
  failed_at timestamp with time zone,
  idempotency_key text,
  failure jsonb,
  progress jsonb,
  progress_updated_at timestamp with time zone,
  worker_id text,
  lease_token text,
  lease_expires_at timestamp with time zone,
  last_heartbeat_at timestamp with time zone
)`,
      `create unique index if not exists qffect_jobs_job_name_idempotency_key_unique
  on qffect_jobs (job_name, idempotency_key)
  where idempotency_key is not null`,
      // `job_id` and `queue_name` use `collate "C"` because claim-order
      // tiebreaks compare them in SQL. Locale or ICU database collations can
      // order them differently from the memory adapter's code-unit ordering;
      // byte-wise/code-point ordering agrees for ASCII ids such as ULIDs.
      `create index if not exists qffect_jobs_claim_queue_priority_due_idx
  on qffect_jobs (queue_name, state, priority, run_at, enqueued_at, job_id)`,
      `create index if not exists qffect_jobs_claim_queue_age_idx
  on qffect_jobs (queue_name, state, run_at, enqueued_at, job_id)`,
      `create index if not exists qffect_jobs_claim_lease_idx
  on qffect_jobs (queue_name, state, lease_expires_at)`,
      `create index if not exists qffect_jobs_completed_retention_idx
  on qffect_jobs (completed_at, job_id)
  where state = 'completed'`,
      `create index if not exists qffect_jobs_failed_retention_idx
  on qffect_jobs (failed_at, job_id)
  where state = 'failed'`,
      // Serves admin inspectJobs' newest-first ordering.
      `create index if not exists qffect_jobs_inspect_enqueued_idx
  on qffect_jobs (enqueued_at desc, job_id desc)`,
      `create table if not exists qffect_queues (
  queue_name text collate "C" primary key,
  paused_at timestamp with time zone not null
)`,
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
  'qffect_jobs_claim_queue_priority_due_idx',
  'qffect_jobs_claim_queue_age_idx',
  'qffect_jobs_claim_lease_idx',
  'qffect_jobs_completed_retention_idx',
  'qffect_jobs_failed_retention_idx',
  'qffect_jobs_inspect_enqueued_idx',
  'qffect_queues',
]

export const migrationLock = sql`
  select pg_advisory_xact_lock(${advisoryLockKeys.migration}, 0)
`
