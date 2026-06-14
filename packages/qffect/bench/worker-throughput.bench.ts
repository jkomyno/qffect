import { bench, describe } from 'vitest'
import { benchOptions, runBatchWorkerScenario, runSingleWorkerScenario } from './fixtures'

describe('Qffect worker throughput', () => {
  bench(
    'single handler: 256 no-op jobs, concurrency 1, 64-byte payloads',
    () => runSingleWorkerScenario({ count: 256, concurrency: 1, payloadBytes: 64 }),
    benchOptions,
  )

  bench(
    'single handler: 512 no-op jobs, concurrency 8, 64-byte payloads',
    () => runSingleWorkerScenario({ count: 512, concurrency: 8, payloadBytes: 64 }),
    benchOptions,
  )

  bench(
    'single handler: 512 no-op jobs, concurrency 32, 64-byte payloads',
    () => runSingleWorkerScenario({ count: 512, concurrency: 32, payloadBytes: 64 }),
    benchOptions,
  )

  bench(
    'single handler: 256 no-op jobs, concurrency 8, 4 KiB payloads',
    () => runSingleWorkerScenario({ count: 256, concurrency: 8, payloadBytes: 4 * 1024 }),
    benchOptions,
  )

  bench(
    'batch handler: 512 no-op jobs, concurrency 32, batch size 32',
    () => runBatchWorkerScenario({ count: 512, concurrency: 32, payloadBytes: 64, batchSize: 32 }),
    benchOptions,
  )
})
