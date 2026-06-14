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

const LEGACY_ARXIV_ID = 'hep-th/9901001'
const LEGACY_ARXIV_URL = `https://arxiv.org/abs/${LEGACY_ARXIV_ID}`
const pdfPath = pdfFilePathForArxivId(DEFAULT_ARXIV_ID)
const legacyPdfPath = pdfFilePathForArxivId(LEGACY_ARXIV_ID)

const removeGeneratedPdf = (filePath: string) =>
  Effect.tryPromise({
    try: () => rm(filePath, { force: true }),
    catch: (cause) => cause,
  }).pipe(Effect.orDie)

const removeGeneratedPdfs = Effect.all([removeGeneratedPdf(pdfPath), removeGeneratedPdf(legacyPdfPath)], {
  discard: true,
})

const fixturePdfContent = (arxivId: string): string => `%PDF-1.7\n% qffect hermetic fixture for arXiv:${arxivId}\n`

const fixtureResponse = (pdfUrl: string): Response | undefined => {
  if (pdfUrl === `https://arxiv.org/pdf/${DEFAULT_ARXIV_ID}`) {
    return new Response(fixturePdfContent(DEFAULT_ARXIV_ID), {
      status: 200,
      headers: { 'content-type': 'application/pdf' },
    })
  }
  if (pdfUrl === `https://arxiv.org/pdf/${LEGACY_ARXIV_ID}`) {
    return new Response(fixturePdfContent(LEGACY_ARXIV_ID), {
      status: 200,
      headers: { 'content-type': 'application/pdf' },
    })
  }
  return undefined
}

const readGeneratedPdf = (filePath: string) =>
  Effect.tryPromise({
    try: () => readFile(filePath),
    catch: (cause) => cause,
  }).pipe(Effect.orDie)

/**
 * In-process `HttpClient` that serves a fixture PDF for the exact arXiv PDF
 * URL the job is expected to derive, and 404s every other request. The default
 * test run never touches the network, and a wrong derived URL fails the job
 * instead of silently passing.
 */
const FixtureHttpClient = Layer.succeed(
  HttpClient.HttpClient,
  HttpClient.make((request, url) => {
    const response = fixtureResponse(url.href) ?? new Response('not found', { status: 404 })
    return Effect.succeed(HttpClientResponse.fromWeb(request, response))
  }),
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
      yield* removeGeneratedPdfs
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

      const written = yield* readGeneratedPdf(pdfPath)
      assert.strictEqual(written.toString('utf8'), fixturePdfContent(DEFAULT_ARXIV_ID))
    }).pipe(Effect.ensuring(removeGeneratedPdfs), Effect.provide(AppLayer)),
  )

  it.effect('downloads a fixture legacy arXiv PDF without treating the id as a nested path', () =>
    Effect.gen(function* () {
      yield* removeGeneratedPdfs
      const qffect = yield* Qffect

      const enqueued = yield* qffect.enqueue(PdfDownloadJob, {
        arxivUrl: LEGACY_ARXIV_URL,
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

      const written = yield* readGeneratedPdf(legacyPdfPath)
      assert.strictEqual(written.toString('utf8'), fixturePdfContent(LEGACY_ARXIV_ID))
    }).pipe(Effect.ensuring(removeGeneratedPdfs), Effect.provide(AppLayer)),
  )
})
