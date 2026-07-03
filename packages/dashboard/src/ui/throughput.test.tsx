import { renderToStaticMarkup } from 'react-dom/server'
import { describe, expect, it } from 'vitest'
import { ThroughputSummary } from './throughput'

describe('ThroughputSummary', () => {
  it('renders per-second rates over the window', () => {
    const html = renderToStaticMarkup(
      <ThroughputSummary throughput={{ windowSeconds: 60, completed: 120, failed: 30 }} />,
    )

    expect(html).toContain('2.0')
    expect(html).toContain('completed/s')
    expect(html).toContain('0.5')
    expect(html).toContain('failed/s')
    expect(html).toContain('last 60s')
  })
})
