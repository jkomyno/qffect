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
    // Nullable at the database level only for terminal records that predate
    // migration version 3; the version-3 check constraint requires it on
    // every non-terminal record, and the runtime always writes it.
    retryPolicy: jsonb('retry_policy'),
    // The version-4 default is historically exact for pre-priority records:
    // every one of them had equal standing, which `0` reproduces precisely
    // under the existing (run_at, enqueued_at) tiebreak (ADR-0023).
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
 * Custom SQLSTATE raised by the version-3 drain guard. The guard lives in the
 * checksummed SQL itself so external migration tooling hits it too; the code
 * lets `migrate` recognize the failure and surface the remediation text as a
 * first-class validation error instead of a generic storage failure.
 */
export const retryPolicyDrainSqlState = 'QFF03'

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
  {
    version: 3,
    description: 'add the resolved retry policy snapshot column for non-terminal records',
    statements: [
      `alter table qffect_jobs add column if not exists retry_policy jsonb`,
      // ADR-0019: the migration must not silently invent missing historical
      // policy data for non-terminal rows. Records enqueued before this
      // version carry only max_attempts and the current due time, so the
      // upgrade requires those rows to be settled first; an operator who
      // prefers to keep them may backfill an explicit snapshot instead.
      // Re-runs stay safe: rows written after the migration always carry
      // the snapshot, so the guard only fires on genuine legacy data.
      `do $qffect$
begin
  if exists (
    select 1
    from qffect_jobs
    where state in ('queued', 'running') and retry_policy is null
  ) then
    raise exception 'qffect migration version 3 found queued or running jobs without a retry policy snapshot. '
      'Drain them before upgrading, or backfill qffect_jobs.retry_policy explicitly '
      '(e.g. jsonb ''{"attempts": <max_attempts>}'' to preserve the old immediate-retry timing).'
      using errcode = '${retryPolicyDrainSqlState}';
  end if;
end
$qffect$`,
      // Terminal records never transition again, so they may keep a null
      // snapshot; everything else must carry one. The constraint makes the
      // single-write-path invariant hold against out-of-band SQL as well.
      `do $qffect$
begin
  if not exists (
    select 1
    from pg_constraint
    where conname = 'qffect_jobs_retry_policy_required'
      and conrelid = 'qffect_jobs'::regclass
  ) then
    alter table qffect_jobs
      add constraint qffect_jobs_retry_policy_required
      check (state in ('completed', 'failed') or retry_policy is not null);
  end if;
end
$qffect$`,
    ],
  },
  {
    version: 4,
    description: 'add the priority column and replace the claim index with a priority-aware one',
    statements: [
      // ADR-0023: the default is historically exact, not invented data —
      // every pre-priority record had equal standing, and `0` with the
      // existing (run_at, enqueued_at) tiebreak reproduces that standing
      // precisely, so no ADR-0019-style drain guard is needed.
      `alter table qffect_jobs add column if not exists priority integer not null default 0`,
      `create index if not exists qffect_jobs_claim_queue_priority_due_idx
  on qffect_jobs (queue_name, state, priority, run_at, enqueued_at)`,
      // A healing replay re-runs every step in order, so version 1 rebuilds
      // the old claim index just for this drop to remove it again — wasted
      // work, but forced by checksum freezing, and it converges.
      `drop index if exists qffect_jobs_claim_queue_due_idx`,
    ],
  },
  {
    version: 5,
    description: 'add the run-at claim index for the priority starvation override',
    statements: [
      // ADR-0027: the aged phase of the claim selects due records ordered by
      // run_at, which the priority-aware claim index cannot serve without a
      // sort, and the aged population is the whole queued backlog. This index
      // serves it — the same shape version 4 dropped, now earning its keep for
      // a different query.
      `create index if not exists qffect_jobs_claim_queue_age_idx
  on qffect_jobs (queue_name, state, run_at, enqueued_at)`,
    ],
  },
  {
    version: 6,
    description: 'add running job progress columns',
    statements: [
      `alter table qffect_jobs add column if not exists progress jsonb`,
      `alter table qffect_jobs add column if not exists progress_updated_at timestamp with time zone`,
    ],
  },
  {
    version: 7,
    description: 'extend claim indexes with the job id tiebreaker',
    statements: [
      // ADR-0023 and ADR-0027 both make job_id the final deterministic
      // tiebreak. Rebuilding the claim indexes with that column lets
      // PostgreSQL satisfy the full claim order from the index instead of
      // adding an incremental tie sort for equal priority/run_at/enqueued_at
      // groups.
      `drop index if exists qffect_jobs_claim_queue_priority_due_idx`,
      `create index if not exists qffect_jobs_claim_queue_priority_due_idx
  on qffect_jobs (queue_name, state, priority, run_at, enqueued_at, job_id)`,
      `drop index if exists qffect_jobs_claim_queue_age_idx`,
      `create index if not exists qffect_jobs_claim_queue_age_idx
  on qffect_jobs (queue_name, state, run_at, enqueued_at, job_id)`,
    ],
  },
  {
    version: 8,
    description: 'add the qffect_queues control table for pausing and resuming queues',
    statements: [
      // ADR-0028: presence of a row means the queue is paused. No backfill —
      // every existing queue is active, which is exactly "no row" — and the
      // table is tiny: at most one row per currently-paused queue.
      `create table if not exists qffect_queues (
  queue_name text primary key,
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
  'qffect_queues',
]

export const migrationLock = sql`
  select pg_advisory_xact_lock(746339, 0)
`
