import { renderToStaticMarkup } from 'react-dom/server'
import { describe, expect, it } from 'vitest'
import { QueueTable } from './queue-table'

describe('QueueTable', () => {
  it('renders paused queues that have no job groups', () => {
    const html = renderToStaticMarkup(<QueueTable groups={[]} pausedQueues={['drained']} />)

    expect(html).toContain('drained')
    expect(html).toContain('Paused')
  })
})
