import { assert, describe, it } from '@effect/vitest'
import { Effect, Layer, Stream } from 'effect'
import { HttpClient, HttpClientResponse } from 'effect/unstable/http'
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

const FIXTURE_PDF_CONTENT = `%PDF-1.7\n% qffect hermetic fixture for arXiv:${DEFAULT_ARXIV_ID}\n`

/**
 * In-process `HttpClient` that serves a fixture PDF for the exact arXiv PDF
 * URL the job is expected to derive, and 404s every other request. The default
 * test run never touches the network, and a wrong derived URL fails the job
 * instead of silently passing.
 */
const FixtureHttpClient = Layer.succeed(
  HttpClient.HttpClient,
  HttpClient.make((request, url) =>
    Effect.succeed(
      HttpClientResponse.fromWeb(
        request,
        url.href === `https://arxiv.org/pdf/${DEFAULT_ARXIV_ID}`
          ? new Response(FIXTURE_PDF_CONTENT, { status: 200, headers: { 'content-type': 'application/pdf' } })
          : new Response('not found', { status: 404 }),
      ),
    ),
  ),
)

// The handler takes `HttpClient` from the environment, so the hermetic run
// substitutes the fixture transport as an ordinary layer on the app layer —
// no factory, and the same job definition the demo and live test use.
const AppLayer = Layer.mergeAll(
  Qffect.layer({
    jobs: [PdfDownloadJob],
    queues: [PdfQueue],
  }).pipe(Layer.provide(QffectStorageMemory)),
  FixtureHttpClient,
)

describe('pdf download queue', () => {
  it.effect('downloads a fixture arXiv PDF through the in-memory queue', () =>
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

      const written = yield* Effect.tryPromise({
        try: () => readFile(pdfPath),
        catch: (cause) => cause,
      }).pipe(Effect.orDie)
      assert.strictEqual(written.toString('utf8'), FIXTURE_PDF_CONTENT)
    }).pipe(Effect.ensuring(removeGeneratedPdf), Effect.provide(AppLayer)),
  )
})
