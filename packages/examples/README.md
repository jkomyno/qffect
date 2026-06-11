# @qffect/examples

Example job definitions, a runnable demo, and integration tests for [`qffect`](../qffect). This is a private workspace package, not a library: it has no exported API, and nothing outside this package consumes it.

Job definitions live in `src/jobs/` so the demo and the integration tests exercise the same queue code without duplication.

## The `pdf.download` job

[`src/jobs/download-arxiv-pdf.ts`](src/jobs/download-arxiv-pdf.ts) defines the `pdf` queue, the `pdf.download` job, its input schema, and three tagged errors (`PdfUrlError`, `PdfDownloadError`, `PdfWriteError`). The job accepts an arXiv abstract URL, derives the matching PDF URL, downloads the PDF with `fetch`, and writes it to `packages/examples/pdf`.

Expected URL, download, and write failures stay in the Effect error channel as tagged errors, ready for a retry policy to act on once the queue or job declares one. The job is storage-agnostic: callers provide the `qffect` runtime and a storage adapter.

## Demo

`src/index.ts` enqueues `pdf.download` with the URL as its idempotency key and processes it over `QffectStorageMemory`. It accepts an optional arXiv abstract URL as the first CLI argument and falls back to `https://arxiv.org/abs/1812.07625`:

```sh
pnpm --filter @qffect/examples demo:queue
# or, from the workspace root:
pnpm demo:queue
```

The demo entrypoint also wires Effect v4's OTLP/HTTP exporter for logs, metrics, and spans (pointing at `http://localhost:4318`). The core `qffect` package stays exporter-agnostic; telemetry wiring belongs to applications, and this demo shows what that looks like.

The integration test in [`__tests__/integration/pdf-download.test.ts`](__tests__/integration/pdf-download.test.ts) runs the same job through the in-memory queue and asserts on the downloaded file.

## Development

```sh
pnpm --filter @qffect/examples typecheck
pnpm --filter @qffect/examples test
pnpm --filter @qffect/examples demo:queue
```

Downloaded PDFs under `packages/examples/pdf` are runtime artifacts and are ignored by git.
