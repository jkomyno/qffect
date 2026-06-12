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
})
