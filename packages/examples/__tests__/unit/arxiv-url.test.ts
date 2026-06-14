import { assert, describe, it } from '@effect/vitest'
import { Effect } from 'effect'
import { basename, dirname, join } from 'node:path'
import {
  arxivPdfUrlFromAbsUrl,
  DEFAULT_ARXIV_ID,
  DEFAULT_ARXIV_URL,
  pdfFilePathForArxivId,
} from 'src/jobs/download-arxiv-pdf'

describe('arxivPdfUrlFromAbsUrl', () => {
  it.effect('derives the PDF URL from an abstract URL', () =>
    Effect.gen(function* () {
      const location = yield* arxivPdfUrlFromAbsUrl(DEFAULT_ARXIV_URL)
      assert.strictEqual(location.arxivId, DEFAULT_ARXIV_ID)
      assert.strictEqual(location.pdfUrl, `https://arxiv.org/pdf/${DEFAULT_ARXIV_ID}`)
    }),
  )

  it.effect('derives the PDF URL from a legacy abstract URL', () =>
    Effect.gen(function* () {
      const location = yield* arxivPdfUrlFromAbsUrl('https://arxiv.org/abs/hep-th/9901001')
      assert.strictEqual(location.arxivId, 'hep-th/9901001')
      assert.strictEqual(location.pdfUrl, 'https://arxiv.org/pdf/hep-th/9901001')
    }),
  )

  it.effect('rejects input that is not a URL', () =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(arxivPdfUrlFromAbsUrl('not a url'))
      assert.strictEqual(error._tag, 'PdfUrlError')
      assert.strictEqual(error.message, 'Expected a valid arXiv abstract URL')
    }),
  )

  it.effect('rejects non-https URLs', () =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(arxivPdfUrlFromAbsUrl('http://arxiv.org/abs/1812.07625'))
      assert.strictEqual(error._tag, 'PdfUrlError')
      assert.strictEqual(error.message, 'Expected an https://arxiv.org URL')
    }),
  )

  it.effect('rejects hosts other than arxiv.org', () =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(arxivPdfUrlFromAbsUrl('https://example.com/abs/1812.07625'))
      assert.strictEqual(error._tag, 'PdfUrlError')
      assert.strictEqual(error.message, 'Expected an https://arxiv.org URL')
    }),
  )

  it.effect('rejects paths outside /abs/', () =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(arxivPdfUrlFromAbsUrl('https://arxiv.org/pdf/1812.07625'))
      assert.strictEqual(error._tag, 'PdfUrlError')
      assert.strictEqual(error.message, 'Expected an arXiv abstract path starting with /abs/')
    }),
  )

  it.effect('rejects an empty arXiv identifier', () =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(arxivPdfUrlFromAbsUrl('https://arxiv.org/abs/'))
      assert.strictEqual(error._tag, 'PdfUrlError')
      assert.strictEqual(error.message, 'Expected an arXiv identifier after /abs/')
    }),
  )
})

describe('pdfFilePathForArxivId', () => {
  it('encodes legacy arXiv ids as one filename segment', () => {
    const outputDirectory = join('tmp', 'pdf')
    const filePath = pdfFilePathForArxivId('hep-th/9901001', outputDirectory)
    assert.strictEqual(dirname(filePath), outputDirectory)
    assert.strictEqual(basename(filePath), 'hep-th%2F9901001.pdf')
  })
})
