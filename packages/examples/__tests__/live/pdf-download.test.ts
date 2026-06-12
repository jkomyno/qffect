import { assert, describe, it } from '@effect/vitest'
import { Effect, Layer, Stream } from 'effect'
import { FetchHttpClient } from 'effect/unstable/http'
import { readFile, rm } from 'node:fs/promises'
import { Qffect } from 'qffect'
import { QffectStorageMemory } from 'qffect/memory'
import {
  DEFAULT_ARXIV_ID,
  DEFAULT_ARXIV_URL,
  PdfDownloadHandler,
  PdfDownloadJob,
  PdfQueue,
  pdfFilePathForArxivId,
} from 'src/jobs/download-arxiv-pdf'

const pdfPath = pdfFilePathForArxivId(DEFAULT_ARXIV_ID)

const removeGeneratedPdf = Effect.tryPromise({
  try: () => rm(pdfPath, { force: true }),
  catch: (cause) => cause,
}).pipe(Effect.orDie)

// Live smoke test: hits the real arxiv.org over the network. Runs only via
// `pnpm test:live` (nightly in CI), never in the default test run. The
// handler requires `HttpClient`; here the real fetch transport satisfies it.
const AppLayer = Layer.mergeAll(
  Qffect.layer({
    jobs: [PdfDownloadJob],
    queues: [PdfQueue],
  }).pipe(Layer.provide(QffectStorageMemory)),
  FetchHttpClient.layer,
)

describe('pdf download queue (live)', () => {
  it.effect('downloads a real arXiv PDF through the in-memory queue', () =>
    Effect.gen(function* () {
      yield* removeGeneratedPdf
      const qffect = yield* Qffect

      const enqueued = yield* qffect.enqueue(PdfDownloadJob, {
        arxivUrl: DEFAULT_ARXIV_URL,
      })

      const events = yield* qffect
        .processJobs({
          queues: [PdfQueue],
          concurrency: 1,
          handlers: [PdfDownloadHandler],
        })
        .pipe(
          Stream.takeUntil(
            (event) =>
              (event.type === 'job.completed' || event.type === 'job.failed') && event.jobId === enqueued.jobId,
          ),
          Stream.runCollect,
        )

      const terminal = events.at(-1)
      assert.strictEqual(terminal?.type, 'job.completed')

      const header = yield* Effect.tryPromise({
        try: () => readFile(pdfPath),
        catch: (cause) => cause,
      }).pipe(Effect.orDie)
      assert.strictEqual(header.subarray(0, 4).toString('utf8'), '%PDF')
    }).pipe(Effect.ensuring(removeGeneratedPdf), Effect.provide(AppLayer)),
  )
})
