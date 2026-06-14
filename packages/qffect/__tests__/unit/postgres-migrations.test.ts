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
  it('keeps shipped migration step checksums frozen', () => {
    assert.deepStrictEqual(
      QffectStoragePostgres.migrations.map(({ version, checksum }) => ({ version, checksum })),
      [
        { version: 1, checksum: '6bd3db6659c173c45ccd36c617108be356bc7332cc429c5668a4f6c2ea69d5fc' },
        { version: 2, checksum: 'ca0520454482fda5ee1ad376428eabc39b21bdbdb4d74b214fa7e088c72e3c86' },
        { version: 3, checksum: '64cd1253dff6b01cf383d03aa6b0791f47426c0e0fc753eb0f2f66198cfda97a' },
        { version: 4, checksum: 'e43171d70d5743f7b4ad50d9446e048c316d4f8df1b27509e684a4a7ef86f8dd' },
        { version: 5, checksum: '925d92d8540afdb01db366459aacdea9c1a5276f50c189f8b4ac514bc3835ecb' },
        { version: 6, checksum: 'a8108a3e1bca3b90d3e617ec0e7324b24f2b615034178f6c3a1318c79ea93d58' },
        { version: 7, checksum: '92f7e330dc2ae7c1612ede1e67ba77c77a2a5cba226fc211bd16cf0a46eb0488' },
        { version: 8, checksum: '7cabd10f31902b78c3f395d62de10a5559803689403fdca465fd2688758fe0d5' },
      ],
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

  it('describes the initial migration', () => {
    const [initial] = QffectStoragePostgres.migrations
    assertDefined(initial)
    assert.strictEqual(initial.description, 'create the qffect_jobs table and its claim and idempotency indexes')
    assert.include(initial.sql, 'create table if not exists qffect_jobs')
    assert.include(initial.sql, 'create unique index if not exists qffect_jobs_job_name_idempotency_key_unique')
  })

  it('describes the retention migration', () => {
    const [, retention] = QffectStoragePostgres.migrations
    assertDefined(retention)
    assert.strictEqual(retention.description, 'add partial retention indexes over terminal record timestamps')
    assert.include(retention.sql, 'create index if not exists qffect_jobs_completed_retention_idx')
    assert.include(retention.sql, 'create index if not exists qffect_jobs_failed_retention_idx')
    assert.include(retention.sql, "where state = 'completed'")
    assert.include(retention.sql, "where state = 'failed'")
  })

  it('describes the retry policy snapshot migration', () => {
    const [, , retryPolicy] = QffectStoragePostgres.migrations
    assertDefined(retryPolicy)
    assert.strictEqual(
      retryPolicy.description,
      'add the resolved retry policy snapshot column for non-terminal records',
    )
    assert.include(retryPolicy.sql, 'alter table qffect_jobs add column if not exists retry_policy jsonb')
    // ADR-0019: legacy non-terminal rows must never get invented policy data —
    // the migration refuses to proceed instead.
    assert.include(retryPolicy.sql, "state in ('queued', 'running') and retry_policy is null")
    assert.include(retryPolicy.sql, 'raise exception')
    // The constraint pins the invariant for rows written after the migration;
    // terminal records may keep a null snapshot because they never transition.
    assert.include(retryPolicy.sql, 'add constraint qffect_jobs_retry_policy_required')
    assert.include(retryPolicy.sql, "check (state in ('completed', 'failed') or retry_policy is not null)")
  })

  it('describes the priority migration', () => {
    const [, , , priority] = QffectStoragePostgres.migrations
    assertDefined(priority)
    assert.strictEqual(
      priority.description,
      'add the priority column and replace the claim index with a priority-aware one',
    )
    // ADR-0023: the default is historically exact for pre-priority records —
    // every one of them had equal standing, which `0` reproduces — so unlike
    // version 3 no drain guard is needed.
    assert.include(priority.sql, 'alter table qffect_jobs add column if not exists priority integer not null default 0')
    assert.include(priority.sql, 'create index if not exists qffect_jobs_claim_queue_priority_due_idx')
    assert.include(priority.sql, '(queue_name, state, priority, run_at, enqueued_at)')
    assert.include(priority.sql, 'drop index if exists qffect_jobs_claim_queue_due_idx')
    assert.notInclude(priority.sql, 'raise exception')
  })

  it('describes the starvation claim index migration', () => {
    const [, , , , starvation] = QffectStoragePostgres.migrations
    assertDefined(starvation)
    assert.strictEqual(starvation.description, 'add the run-at claim index for the priority starvation override')
    // ADR-0027: the aged phase orders by run_at, which the priority-aware
    // index cannot serve without a sort, so it gets its own index.
    assert.include(starvation.sql, 'create index if not exists qffect_jobs_claim_queue_age_idx')
    assert.include(starvation.sql, '(queue_name, state, run_at, enqueued_at)')
    assert.notInclude(starvation.sql, 'raise exception')
  })

  it('describes the claim tiebreaker index migration', () => {
    const [, , , , , , tiebreaker] = QffectStoragePostgres.migrations
    assertDefined(tiebreaker)
    assert.strictEqual(tiebreaker.description, 'extend claim indexes with the job id tiebreaker')
    assert.include(tiebreaker.sql, 'drop index if exists qffect_jobs_claim_queue_priority_due_idx')
    assert.include(tiebreaker.sql, 'drop index if exists qffect_jobs_claim_queue_age_idx')
    assert.include(tiebreaker.sql, '(queue_name, state, priority, run_at, enqueued_at, job_id)')
    assert.include(tiebreaker.sql, '(queue_name, state, run_at, enqueued_at, job_id)')
    assert.notInclude(tiebreaker.sql, 'raise exception')
  })
})
