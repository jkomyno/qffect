# @qffect/examples

## Purpose

`@qffect/examples` contains reusable example job definitions, runnable demos, and integration tests for `qffect`. It is a private workspace package, not a library API.

Job definitions live in `src/jobs/` so demos and integration tests exercise the same queue code without duplication.

## High-Level Behavior

The package currently defines one job, `pdf.download`, in `src/jobs/download-arxiv-pdf.ts`. The job accepts an arXiv abstract URL, derives the matching PDF URL, downloads the PDF with `fetch`, and writes it to `packages/examples/pdf`.

The job models expected URL, download, and write failures as tagged errors in the Effect error channel. It stays storage-agnostic: callers provide a `qffect` runtime and storage adapter.

The main demo enqueues the `pdf.download` job, processes it with the `QffectStorageMemory` layer, and writes the downloaded PDF under `packages/examples/pdf`. The integration test in `__tests__/integration/pdf-download.test.ts` runs the same job through the in-memory queue and asserts on the downloaded file.

The demo entrypoint wires Effect v4's OTLP/HTTP exporter for logs, metrics, and spans. The core `qffect` package remains exporter-agnostic.

## Entrypoints

### `src/index.ts`

Runs the queue demo. It accepts an optional arXiv abstract URL as the first CLI argument and falls back to `https://arxiv.org/abs/1812.07625`.

This package has no exported library API. Its runnable entrypoint has this CLI shape:

```ts
type DemoQueueCommand = (arxivUrl?: string) => void
```

```bash
pnpm --filter @qffect/examples demo:queue
```

The root workspace also exposes the same demo:

```bash
pnpm demo:queue
```

### `src/jobs/download-arxiv-pdf.ts`

Defines the `pdf.download` job, its `pdf` queue, the input schema, and the tagged error types (`PdfUrlError`, `PdfDownloadError`, `PdfWriteError`). Demos and tests import it relatively; nothing outside this package consumes it.

## Development

Useful package scripts:

- `pnpm --filter @qffect/examples typecheck`
- `pnpm --filter @qffect/examples test`
- `pnpm --filter @qffect/examples demo:queue`

Generated PDFs under `packages/examples/pdf` are runtime artifacts and are ignored by git.
