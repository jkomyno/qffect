import { bench, describe } from 'vitest'
import { benchOptions, runBatchWorkerScenario, runSingleWorkerScenario } from './fixtures'
import { withBenchPromiseThreshold } from './thresholds'

const workerBenchThresholdMillis = 1_500

describe('Qffect worker throughput', () => {
  bench(
    'single handler: 256 no-op jobs, concurrency 1, 64-byte payloads',
    () =>
      withBenchPromiseThreshold('worker single handler 256 jobs / concurrency 1', workerBenchThresholdMillis, () =>
        runSingleWorkerScenario({ count: 256, concurrency: 1, payloadBytes: 64 }),
      ),
    benchOptions,
  )

  bench(
    'single handler: 512 no-op jobs, concurrency 8, 64-byte payloads',
    () =>
      withBenchPromiseThreshold('worker single handler 512 jobs / concurrency 8', workerBenchThresholdMillis, () =>
        runSingleWorkerScenario({ count: 512, concurrency: 8, payloadBytes: 64 }),
      ),
    benchOptions,
  )

  bench(
    'single handler: 512 no-op jobs, concurrency 32, 64-byte payloads',
    () =>
      withBenchPromiseThreshold('worker single handler 512 jobs / concurrency 32', workerBenchThresholdMillis, () =>
        runSingleWorkerScenario({ count: 512, concurrency: 32, payloadBytes: 64 }),
      ),
    benchOptions,
  )

  bench(
    'single handler: 256 no-op jobs, concurrency 8, 4 KiB payloads',
    () =>
      withBenchPromiseThreshold('worker single handler 256 jobs / 4 KiB payloads', workerBenchThresholdMillis, () =>
        runSingleWorkerScenario({ count: 256, concurrency: 8, payloadBytes: 4 * 1024 }),
      ),
    benchOptions,
  )

  bench(
    'batch handler: 512 no-op jobs, concurrency 32, batch size 32',
    () =>
      withBenchPromiseThreshold('worker batch handler 512 jobs / batch size 32', workerBenchThresholdMillis, () =>
        runBatchWorkerScenario({ count: 512, concurrency: 32, payloadBytes: 64, batchSize: 32 }),
      ),
    benchOptions,
  )
})
