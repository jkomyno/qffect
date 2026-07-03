import { assert, describe, it } from '@effect/vitest'
import { assertDefined } from '@effect/vitest/utils'
import { QffectStoragePostgres } from 'src/postgres'

describe('QffectStoragePostgres.migrations', () => {
  it('numbers migrations contiguously from version 1', () => {
    assert.deepStrictEqual(
      QffectStoragePostgres.migrations.map((migration) => migration.version),
      QffectStoragePostgres.migrations.map((_, index) => index + 1),
    )
  })

  // Applied migration steps are immutable: their checksum is recorded in the
  // database ledger and re-verified on every startup, so changing a shipped
  // step's statements would fail validation in every existing deployment.
  // If this assertion fails, revert the step and add a new version instead.
  // Only extend the expected list when shipping a genuinely new version.
  // Exception: the pre-release v1-v8 ledger was deliberately collapsed before
  // any deployment could hold the old checksums.
  it('keeps shipped migration step checksums frozen', () => {
    assert.deepStrictEqual(
      QffectStoragePostgres.migrations.map(({ version, checksum }) => ({ version, checksum })),
      [{ version: 1, checksum: '32aed1e6d9a45c09eabfe05280e66ef78b6d1d0afecda9a0666f284e77c1f0b7' }],
    )
  })

  it('renders each artifact as a self-contained idempotent script that records its own version', () => {
    for (const migration of QffectStoragePostgres.migrations) {
      // Ledger bootstrap comes first, so the artifact works on a fresh database
      // and upgrades ledgers created by earlier qffect releases.
      assert.include(migration.sql, 'create table if not exists qffect_schema_migrations')
      assert.include(migration.sql, 'alter table qffect_schema_migrations add column if not exists checksum text;')

      // The ledger upsert closes the artifact: it only runs after every DDL
      // statement succeeded, and it backfills checksum-less rows on re-runs.
      assert.include(
        migration.sql,
        `values (${migration.version}, '${migration.checksum}', '${migration.description}')`,
      )
      assert.match(migration.sql.trimEnd(), /where qffect_schema_migrations\.checksum is null;$/)
    }
  })

  it('describes the baseline migration', () => {
    const [baseline] = QffectStoragePostgres.migrations
    assertDefined(baseline)
    assert.strictEqual(
      baseline.description,
      'create the qffect baseline schema: job and queue-control tables, claim, idempotency, retention, and inspection indexes',
    )
    assert.include(baseline.sql, 'create table if not exists qffect_jobs')
    assert.include(baseline.sql, 'job_id text collate "C" primary key')
    assert.include(baseline.sql, 'queue_name text collate "C" not null')
    assert.include(baseline.sql, 'constraint qffect_jobs_retry_policy_required')
    assert.include(baseline.sql, "check (state in ('completed', 'failed') or retry_policy is not null)")
    assert.include(baseline.sql, 'qffect_jobs_job_name_idempotency_key_unique')
    assert.include(baseline.sql, 'qffect_jobs_claim_queue_priority_due_idx')
    assert.include(baseline.sql, 'qffect_jobs_claim_queue_age_idx')
    assert.include(baseline.sql, 'qffect_jobs_claim_lease_idx')
    assert.include(baseline.sql, 'qffect_jobs_completed_retention_idx')
    assert.include(baseline.sql, 'qffect_jobs_failed_retention_idx')
    assert.include(baseline.sql, 'qffect_jobs_inspect_enqueued_idx')
    assert.include(baseline.sql, 'create table if not exists qffect_queues')
    assert.include(baseline.sql, 'queue_name text collate "C" primary key')
  })
})
