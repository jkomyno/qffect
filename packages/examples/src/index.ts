import { NodeHttpClient, NodeRuntime } from '@effect/platform-node'
import { DateTime, Effect, Layer, Schema, Stream } from 'effect'
import { Otlp } from 'effect/unstable/observability'
import { Qffect } from 'qffect'
import type { WorkerEvent } from 'qffect'
import { QffectStorageMemory } from 'qffect/memory'
import { DEFAULT_ARXIV_URL, PdfDownloadHandler, PdfDownloadJob, PdfQueue } from './jobs/download-arxiv-pdf'

class PdfDemoError extends Schema.TaggedErrorClass<PdfDemoError>()('PdfDemoError', {
  message: Schema.String,
}) {}

const arxivUrl = process.argv[2] ?? DEFAULT_ARXIV_URL

/**
 * Telemetry: qffect's spans (`Qffect.enqueue`, `qffect run pdf.download`, ...),
 * `Effect.log` lines, and `Metric` values all flow through Effect's Tracer,
 * Logger, and Metric services; exporter layers decide where they go.
 *
 * This uses Effect v4's native OTLP exporter, which ships all three signals
 * over OTLP/HTTP to the collector at `baseUrl` — try
 * `docker run --rm -p 3000:3000 -p 4318:4318 grafana/otel-lgtm`, then browse
 * http://localhost:3000. Without a collector the demo still works: exports are
 * dropped after the failed flush, and log lines keep printing to the console.
 *
 * Alternatives: per-signal `OtlpTracer` / `OtlpLogger` / `OtlpMetrics`,
 * `PrometheusMetrics` (pull-style scrape endpoint), `DevTools.layerWebSocket()`
 * from `effect/unstable/devtools`, or the OpenTelemetry JS SDK bridge in
 * `@effect/opentelemetry`.
 */
const TelemetryLayer = Otlp.layerJson({
  baseUrl: 'http://localhost:4318',
  resource: { serviceName: 'qffect-pdf-demo' },
}).pipe(Layer.provide(NodeHttpClient.layerUndici))

// The handler requires `HttpClient`, so the worker effect does too; the demo
// satisfies it with the undici transport as an ordinary layer.
const AppLayer = Layer.mergeAll(
  Qffect.layer({
    jobs: [PdfDownloadJob],
    queues: [PdfQueue],
  }).pipe(Layer.provide(QffectStorageMemory)),
  TelemetryLayer,
  NodeHttpClient.layerUndici,
)

const program = Effect.gen(function* () {
  const qffect = yield* Qffect
  const enqueued = yield* qffect.enqueue(PdfDownloadJob, { arxivUrl }, { idempotency: { key: arxivUrl } })
  yield* Effect.log(`Queued ${PdfDownloadJob.name} as ${enqueued.jobId} (${enqueued.outcome})`)

  const events = yield* qffect
    .processJobs({
      queues: [PdfQueue],
      concurrency: 1,
      handlers: [PdfDownloadHandler],
    })
    .pipe(
      Stream.tap((event) => Effect.log(formatWorkerEvent(event))),
      Stream.takeUntil(
        (event) => (event.type === 'job.completed' || event.type === 'job.failed') && event.jobId === enqueued.jobId,
      ),
      Stream.runCollect,
    )

  const terminal = events.at(-1)
  if (terminal?.type === 'job.failed') {
    return yield* new PdfDemoError({
      message: terminal.failure.message,
    })
  }
})

NodeRuntime.runMain(program.pipe(Effect.provide(AppLayer)))

const formatWorkerEvent = (event: WorkerEvent): string => {
  switch (event.type) {
    case 'job.claimed':
      return `Claimed ${event.jobName} ${event.jobId}`
    case 'job.started':
      return `Started ${event.jobName} ${event.jobId} attempt ${event.attempt}`
    case 'job.completed':
      return `Completed ${event.jobName} ${event.jobId} attempt ${event.attempt}`
    case 'job.retrying':
      return `Retrying ${event.jobName} ${event.jobId} at ${DateTime.formatIso(event.nextRunAt)}`
    case 'job.failed':
      return `Failed ${event.jobName} ${event.jobId}: ${event.failure.message}`
    case 'job.lost':
      return `Lost ${event.jobName} ${event.jobId}: ${event.reason}`
    case 'worker.idle':
      return `Worker idle for ${event.queueNames.join(', ')}`
    case 'worker.pruned':
      return `Pruned ${event.deletedCompleted} completed and ${event.deletedFailed} failed records`
  }

  const exhaustive: never = event
  return exhaustive
}
