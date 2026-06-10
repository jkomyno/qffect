import { Effect, Schema } from 'effect'
import { mkdir, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { defineJob, defineQueue } from 'qffect'
import type { JobDefinition, JobRunArgs, QueueDefinition } from 'qffect'

export const DEFAULT_ARXIV_ID = '1812.07625'
export const DEFAULT_ARXIV_URL: string = `https://arxiv.org/abs/${DEFAULT_ARXIV_ID}`
// Resolves to `packages/examples/pdf` from both `src/jobs/` and the unbundled `build/jobs/` output.
export const defaultPdfDirectory: string = fileURLToPath(new URL('../../pdf', import.meta.url))

export interface PdfDownloadInput {
  readonly arxivUrl: string
}

export const PdfDownloadInput: Schema.Codec<
  PdfDownloadInput,
  {
    readonly arxivUrl: string
  },
  never,
  never
> = Schema.Struct({
  arxivUrl: Schema.String,
})

export interface PdfDownloadResult {
  readonly arxivId: string
  readonly pdfUrl: string
  readonly filePath: string
  readonly bytes: number
}

export class PdfUrlError extends Schema.TaggedErrorClass<PdfUrlError>()('PdfUrlError', {
  arxivUrl: Schema.String,
  message: Schema.String,
}) {}

export class PdfDownloadError extends Schema.TaggedErrorClass<PdfDownloadError>()('PdfDownloadError', {
  url: Schema.String,
  message: Schema.String,
  status: Schema.optionalKey(Schema.Number),
}) {}

export class PdfWriteError extends Schema.TaggedErrorClass<PdfWriteError>()('PdfWriteError', {
  filePath: Schema.String,
  message: Schema.String,
}) {}

export type PdfJobError = PdfUrlError | PdfDownloadError | PdfWriteError

export const PdfQueue: QueueDefinition<'pdf'> = defineQueue({
  name: 'pdf',
  concurrency: 2,
})

export const PdfDownloadJob: JobDefinition<'pdf.download', PdfDownloadInput, PdfJobError> = defineJob({
  name: 'pdf.download',
  queue: PdfQueue,
  input: PdfDownloadInput,
  run: ({ input }: JobRunArgs<PdfDownloadInput>) =>
    Effect.gen(function* () {
      const result = yield* downloadPdf(input)
      yield* Effect.log(`Downloaded ${result.pdfUrl} to ${result.filePath}`)
    }),
})

export interface ArxivPdfLocation {
  readonly arxivId: string
  readonly pdfUrl: string
}

export const arxivPdfUrlFromAbsUrl: (arxivUrl: string) => Effect.Effect<ArxivPdfLocation, PdfUrlError> = Effect.fn(
  'arxivPdfUrlFromAbsUrl',
)(function* (arxivUrl: string): Effect.fn.Return<ArxivPdfLocation, PdfUrlError> {
  const url = yield* Effect.try({
    try: () => new URL(arxivUrl),
    catch: () =>
      new PdfUrlError({
        arxivUrl,
        message: 'Expected a valid arXiv abstract URL',
      }),
  })

  if (url.protocol !== 'https:' || url.hostname !== 'arxiv.org') {
    return yield* Effect.fail(
      new PdfUrlError({
        arxivUrl,
        message: 'Expected an https://arxiv.org URL',
      }),
    )
  }

  if (!url.pathname.startsWith('/abs/')) {
    return yield* Effect.fail(
      new PdfUrlError({
        arxivUrl,
        message: 'Expected an arXiv abstract path starting with /abs/',
      }),
    )
  }

  const arxivId = url.pathname.slice('/abs/'.length)
  if (arxivId.length === 0) {
    return yield* Effect.fail(
      new PdfUrlError({
        arxivUrl,
        message: 'Expected an arXiv identifier after /abs/',
      }),
    )
  }

  return {
    arxivId,
    pdfUrl: `https://arxiv.org/pdf/${arxivId}`,
  }
})

export const pdfFilePathForArxivId = (arxivId: string, outputDirectory: string = defaultPdfDirectory): string =>
  join(outputDirectory, `${arxivId}.pdf`)

export const downloadPdf: (
  input: PdfDownloadInput,
  outputDirectory?: string,
) => Effect.Effect<PdfDownloadResult, PdfJobError> = Effect.fn('downloadPdf')(function* (
  input: PdfDownloadInput,
  outputDirectory: string = defaultPdfDirectory,
): Effect.fn.Return<PdfDownloadResult, PdfJobError> {
  const { arxivId, pdfUrl } = yield* arxivPdfUrlFromAbsUrl(input.arxivUrl)
  const response = yield* Effect.tryPromise({
    try: () => fetch(pdfUrl),
    catch: (cause) =>
      new PdfDownloadError({
        url: pdfUrl,
        message: formatUnknown(cause),
      }),
  })

  if (!response.ok) {
    return yield* Effect.fail(
      new PdfDownloadError({
        url: pdfUrl,
        status: response.status,
        message: `HTTP ${response.status} while downloading PDF`,
      }),
    )
  }

  const arrayBuffer = yield* Effect.tryPromise({
    try: () => response.arrayBuffer(),
    catch: (cause) =>
      new PdfDownloadError({
        url: pdfUrl,
        message: formatUnknown(cause),
      }),
  })
  const bytes = new Uint8Array(arrayBuffer)
  const filePath = pdfFilePathForArxivId(arxivId, outputDirectory)

  yield* Effect.tryPromise({
    try: () => mkdir(outputDirectory, { recursive: true }),
    catch: (cause) =>
      new PdfWriteError({
        filePath,
        message: formatUnknown(cause),
      }),
  })
  yield* Effect.tryPromise({
    try: () => writeFile(filePath, bytes),
    catch: (cause) =>
      new PdfWriteError({
        filePath,
        message: formatUnknown(cause),
      }),
  })

  return {
    arxivId,
    pdfUrl,
    filePath,
    bytes: bytes.byteLength,
  }
})

const formatUnknown = (value: unknown): string => {
  if (value instanceof Error) {
    return value.message
  }
  if (typeof value === 'string') {
    return value
  }
  return String(value)
}
