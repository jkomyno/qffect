// Plain-language definitions for qffect domain concepts, surfaced through
// InfoTooltip so the dashboard teaches its own vocabulary. Keep each entry to a
// sentence or two and tied to the term as the UI uses it.

export const concepts = {
  overview: 'A live snapshot of queue health: waiting work, jobs in flight, and failure pressure across every queue.',
  queue:
    'A named channel jobs are enqueued into. Workers claim jobs from a queue in priority and run order. A queue can be paused to stop new claims.',
  worker:
    'A process that claims jobs, runs them, and heartbeats while working. Workers here are inferred from jobs currently running.',
  job: 'A single unit of work: an encoded payload plus its queue, retry policy, and attempt history. A job moves from queued to running to completed or failed.',
  failure:
    'A job attempt that ended in an error. Failures are grouped by job, kind, and message so recurring problems stand out.',
  backlog: 'Jobs waiting to run: work that is due now plus work scheduled for later.',
  due: 'Backlogged jobs whose scheduled run time has arrived, ready to be claimed.',
  delayed: 'Backlogged jobs scheduled for a future time, not yet eligible to be claimed.',
  running: 'Jobs currently claimed by a worker and executing.',
  expiredClaims:
    'Jobs whose lease lapsed without a heartbeat. The worker likely died, so the job becomes claimable again.',
  failed: 'Jobs that exhausted their retries or hit an unrecoverable error.',
  completed: 'Jobs that finished successfully.',
  terminal:
    'Completed and failed jobs together. Terminal records are retained for inspection and removed by the retention policy.',
  pausedQueue: 'A queue where new claims are blocked. Jobs already running keep going and settle normally.',
  lease:
    'A time-bound hold a worker takes on a job. The worker must heartbeat before the lease expires or the job is reclaimed.',
  heartbeat: 'A periodic signal from a worker that it is still running a job, which extends the lease.',
  idempotencyKey: 'A caller-supplied key that stops the same logical job from being enqueued twice.',
  priority: 'Lower numbers run first. Within a priority, jobs run in the order they became due.',
  retryPolicy: 'How many attempts a failed job gets, and how long to wait between them (fixed or exponential backoff).',
  prune: 'Remove terminal job records according to the retention policy to reclaim storage.',
  replay: 'Re-enqueue a terminal job as a brand new job, leaving the original record untouched.',
  throughput:
    'Jobs that reached a terminal state per second, measured over a trailing window. It reflects how fast workers are settling jobs right now.',
} as const

export type ConceptKey = keyof typeof concepts
