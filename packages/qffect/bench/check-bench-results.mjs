// Fails a benchmark run whose iterations errored. `vitest bench` exits 0 even
// when every iteration of a bench throws (for example a withBenchThreshold
// violation): the errored bench is simply reported with no samples. This gate
// walks the --outputJson report and requires every benchmark to have completed
// at least one sample, so threshold violations fail `pnpm bench` locally and
// turn the bench workflow red in CI.
import { readFileSync } from 'node:fs'
import process from 'node:process'

const [, , reportPath] = process.argv
if (reportPath === undefined) {
  console.error('usage: node bench/check-bench-results.mjs <bench-report.json>')
  process.exit(2)
}

const report = JSON.parse(readFileSync(reportPath, 'utf8'))

const failed = []
let total = 0
for (const file of report.files ?? []) {
  for (const group of file.groups ?? []) {
    for (const benchmark of group.benchmarks ?? []) {
      total += 1
      const sampleCount = benchmark.sampleCount ?? 0
      if (sampleCount <= 0) {
        failed.push(`${group.fullName} > ${benchmark.name}`)
      }
    }
  }
}

if (total === 0) {
  console.error(`No benchmarks found in ${reportPath}; the bench run did not execute anything.`)
  process.exit(1)
}

if (failed.length > 0) {
  console.error(`${failed.length} benchmark(s) recorded no samples (iterations errored, e.g. a threshold violation):`)
  for (const name of failed) {
    console.error(`  - ${name}`)
  }
  process.exit(1)
}

console.log(`All ${total} benchmarks recorded samples.`)
