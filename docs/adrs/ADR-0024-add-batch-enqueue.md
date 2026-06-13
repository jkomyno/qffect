# ADR-0024: Add batch enqueue

- Date: 2026-06-13
- Status: Proposed

## Context

`enqueue` inserts one record per call, so a producer with N jobs pays N
storage round trips — each a PostgreSQL statement (two when idempotent) under
its own transient-retry budget — for what is logically one write. COMPARISON.md
records the gap: both compared libraries ship a bulk enqueue, one of them
without deduplication.

The contract that must survive batching is idempotency: keys deduplicate per
job name while the deduplicating record is retained (ADR-0018 releases a key
when its record is pruned), and a dedup is a success variant of
`EnqueueResult`, never an error.

## Decision

Add `enqueueAll`, typed against one job contract, writing the whole batch
through one storage operation in a single transaction. Its semantics are one
sentence: **`enqueueAll` behaves exactly as enqueueing the entries one at a
time in order, except that the writes are atomic.**

```ts
export interface EnqueueAllEntry<Input> {
  readonly input: Input
  readonly options?: EnqueueOptions
}

export interface QffectService {
  readonly enqueueAll: <Input>(
    job: JobDefinition<string, Input>,
    entries: Arr.NonEmptyReadonlyArray<EnqueueAllEntry<Input>>,
  ) => Effect.Effect<Arr.NonEmptyReadonlyArray<EnqueueResult>, QffectEnqueueError, QffectIdGenerator>
}
```

The result is positional: one `EnqueueResult` per entry, in entry order, each
`'enqueued'` with the new job id or `'idempotent'` with the surviving job id.
Positional is the only lossless shape — entries have no unique key to map by
(idempotency keys may repeat within a batch, and most entries have none).

The sequential-equivalence sentence settles the contested cases:

- **Duplicate idempotency keys within one batch** are not a caller bug: the
  first occurrence inserts and later occurrences report `'idempotent'` with
  the first one's job id, exactly as N sequential calls would behave.
- **Deduplication against existing records** stays per item, per job name,
  while the retained record holds the key.
- **A dedup stays a success variant.** An error would fail entries that did
  insert and break equivalence with the loop this replaces.

**Validation precedes every write.** Each entry's input is encoded through the
job's codec and each entry's options are checked before storage is touched;
one invalid entry fails the whole call with the existing typed errors
(`EnqueueInputError`, `InvalidEnqueueOptionsError`), the failing entry's
position carried in the error's issue paths, and nothing is written. Combined
with the transactional write, the call is all-or-nothing: after a failure of
any kind, storage holds none of the batch.

**The storage port keeps exactly one insert operation.** `enqueueBatch`
replaces `enqueue`, for the reason ADR-0020 replaced `claim` with
`claimBatch`: a single-record method that must delegate to the batch one is
contract noise, and one that need not delegate is a second insert path that
can drift. Single `enqueue` passes a one-element array and reads the first
result.

```ts
export interface EnqueueBatchStorageRequest {
  readonly records: Arr.NonEmptyReadonlyArray<StoredJobRecord>
}

export interface QffectStorageService {
  readonly enqueueBatch: (
    request: EnqueueBatchStorageRequest,
  ) => Effect.Effect<Arr.NonEmptyReadonlyArray<EnqueueResult>, QffectStorageError>
}
```

The in-memory adapter implements `enqueueBatch` as one synchronous transition:
it validates the whole batch first (duplicate job ids against the store and
within the batch), then walks entries in order applying the same per-item
idempotency logic — including against keys earlier entries of the same batch
just claimed — through the single record write path. Validation-before-write
is what makes the synchronous step all-or-nothing.

The PostgreSQL adapter implements it as one transaction, transient-retried as
a whole like `claimBatch`: one multi-row conflict-guarded insert returning the
inserted ids, then one select resolving the keys that did not insert to their
surviving job ids. `on conflict do nothing` already gives within-statement
duplicates the first-wins semantics the contract requires, and the positional
result is restored from entry order, as `claimBatch` restores claim order
after `returning`.

No worker-side behavior changes: the records a batch inserts are
indistinguishable from sequentially enqueued ones.

## Alternatives considered

**Heterogeneous batches (multiple contracts per call).** Deferred. The typing
cost is real — the signature would need per-element pairing of a contract with
its input, erasing the inference `enqueueAll` keeps — and it buys nothing
atomicity-wise that one call per contract does not; ADR-0020 rejected
mixed-job batches on the worker side for the same boundary reasons.

**Reject within-batch duplicate keys as a caller bug.** Rejected. The
sequential loop this replaces accepts them today and resolves them by
deduplication; a batch API stricter than the loop it replaces would make
"batch the existing calls" a behavior change, and the sequential-equivalence
contract is the one callers can already reason about.

**A keyed result map instead of a positional array.** Rejected. There is no
total unique key over entries — inputs may be identical and idempotency keys
may repeat — so position is the only honest join key between request and
result.

**Keep `enqueue` on the port next to `enqueueBatch`.** Rejected, as ADR-0020
rejected keeping `claim`: two insert paths per adapter are a drift bug class,
and pre-stable the cheaper contract is the smaller one.

## Consequences

The storage port changes incompatibly: `enqueue` is gone and `enqueueBatch` is
required. Built-in adapters, custom adapters, and tests migrate by wrapping
one record and reading one result — acceptable pre-stable, by the precedent
and reasoning of ADR-0020's claim-side change.

Producers get one round trip and one transaction per logical batch. The public
API gains one method typed like `enqueue`; no event, policy, or worker change.
COMPARISON.md's batch-enqueue row flips when this ships — with deduplication,
which one compared library's bulk enqueue lacks.

Tests must cover the equivalence contract in both adapters:

- results are positional and mixed outcomes map to the right entries;
- duplicate keys within one batch: first inserts, later entries report the
  first's job id;
- per-item dedup against an existing retained record, and key reuse after the
  record is pruned (ADR-0018);
- atomicity: a storage failure mid-batch leaves no record of the batch behind
  (transaction rollback in PostgreSQL, validation-before-write in memory);
- an invalid entry fails the call before any write, naming the entry's
  position;
- single `enqueue` keeps its exact behavior through the batch port.

## Links

- [ADR-0007: Define the high-level Effect API](./ADR-0007-define-high-level-effect-api.md)
- [ADR-0010: Productionize storage with PostgreSQL](./ADR-0010-productionize-storage-with-postgresql.md)
- [ADR-0018: Bound terminal record retention](./ADR-0018-bound-terminal-record-retention.md)
- [ADR-0020: Add durable batch handlers](./ADR-0020-add-durable-batch-handlers.md)
