import { assert, describe, it } from '@effect/vitest'
import { Effect, Layer, Stream } from 'effect'
import { readFile, rm } from 'node:fs/promises'
import { Qffect } from 'qffect'
import { QffectStorageMemory } from 'qffect/memory'
import {
  DEFAULT_ARXIV_ID,
  DEFAULT_ARXIV_URL,
  PdfDownloadJob,
  PdfQueue,
  pdfFilePathForArxivId,
} from 'src/jobs/download-arxiv-pdf'

const pdfPath = pdfFilePathForArxivId(DEFAULT_ARXIV_ID)

const removeGeneratedPdf = Effect.tryPromise({
  try: () => rm(pdfPath, { force: true }),
  catch: (cause) => cause,
}).pipe(Effect.orDie)

const AppLayer = Layer.mergeAll(
  Qffect.layer({
    jobs: [PdfDownloadJob],
    queues: [PdfQueue],
  }).pipe(Layer.provide(QffectStorageMemory)),
)

describe('pdf download queue', () => {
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
