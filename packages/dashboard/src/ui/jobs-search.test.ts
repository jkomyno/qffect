import { describe, expect, it } from 'vitest'
import { normalizeJobsSearch } from './jobs-search'

describe('jobs URL search state', () => {
  it('normalizes explicit filters, sort, and pagination', () => {
    expect(
      normalizeJobsSearch({
        q: ' api ',
        state: 'failed',
        page: '3',
        sort: 'queueName',
        dir: 'asc',
      }),
    ).toEqual({
      q: 'api',
      state: 'failed',
      page: 3,
      sort: 'queueName',
      dir: 'asc',
    })
  })

  it('falls back to stable defaults for malformed shared links', () => {
    expect(
      normalizeJobsSearch({
        q: '   ',
        state: 'unknown',
        page: '-2',
        sort: 'bad',
        dir: 'sideways',
      }),
    ).toEqual({
      state: 'all',
      page: 1,
      sort: 'runAt',
      dir: 'desc',
    })
  })
})
