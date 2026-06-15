import { renderToStaticMarkup } from 'react-dom/server'
import { describe, expect, it } from 'vitest'
import { concepts } from './concepts'
import { InfoTooltip } from './info-tooltip'

describe('InfoTooltip', () => {
  it('renders the concept definition in a tooltip wired to its trigger', () => {
    const html = renderToStaticMarkup(<InfoTooltip concept="lease" label="a lease" />)

    expect(html).toContain('role="tooltip"')
    expect(html).toContain(concepts.lease)
  })

  it('labels the trigger button for screen readers', () => {
    const html = renderToStaticMarkup(<InfoTooltip concept="worker" label="a worker" />)

    expect(html).toContain('aria-label="What is a worker?"')
    expect(html).toContain('aria-describedby=')
  })
})
