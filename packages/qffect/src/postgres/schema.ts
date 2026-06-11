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
  ],
)

export const migrations = [
  sql`
    create table if not exists qffect_jobs (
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
    )
  `,
  sql`
    create unique index if not exists qffect_jobs_job_name_idempotency_key_unique
      on qffect_jobs (job_name, idempotency_key)
      where idempotency_key is not null
  `,
  sql`
    create index if not exists qffect_jobs_claim_queue_due_idx
      on qffect_jobs (queue_name, state, run_at, enqueued_at)
  `,
  sql`
    create index if not exists qffect_jobs_claim_lease_idx
      on qffect_jobs (queue_name, state, lease_expires_at)
  `,
  sql`
    create table if not exists qffect_schema_migrations (
      version integer primary key,
      applied_at timestamp with time zone not null default now()
    )
  `,
  sql`
    insert into qffect_schema_migrations (version)
    values (1)
    on conflict (version) do nothing
  `,
] as const
