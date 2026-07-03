import { type KeyboardEvent, useEffect, useId, useState } from 'react'
import { Info } from 'lucide-react'
import { concepts, type ConceptKey } from './concepts'

interface InfoTooltipProps {
  readonly concept: ConceptKey
  readonly label: string
}

// Accessible concept tooltip: the trigger is a real button reachable by
// keyboard, and the bubble stays in the DOM with role="tooltip" so it is wired
// through aria-describedby.
export function InfoTooltip({ concept, label }: InfoTooltipProps) {
  const id = useId()
  const [dismissed, setDismissed] = useState(false)
  const [hovered, setHovered] = useState(false)

  // Only swallow Escape while the tooltip is actually visible; once dismissed,
  // the key must keep propagating so enclosing dismissable UI still receives it.
  useEffect(() => {
    const ownerDocument = globalThis.document

    if (!hovered || dismissed || ownerDocument === undefined) {
      return
    }

    const dismissOnEscape = (event: globalThis.KeyboardEvent) => {
      if (event.key === 'Escape') {
        setDismissed(true)
        event.stopPropagation()
      }
    }

    ownerDocument.addEventListener('keydown', dismissOnEscape)
    return () => ownerDocument.removeEventListener('keydown', dismissOnEscape)
  }, [hovered, dismissed])

  const handleKeyDown = (event: KeyboardEvent<HTMLSpanElement>) => {
    if (event.key === 'Escape' && !dismissed) {
      setDismissed(true)
      event.stopPropagation()
    }
  }

  return (
    <span
      className={dismissed ? 'info-tip info-tip-dismissed' : 'info-tip'}
      onBlur={() => setDismissed(false)}
      onKeyDown={handleKeyDown}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => {
        setHovered(false)
        setDismissed(false)
      }}
    >
      <button type="button" className="info-tip-trigger" aria-label={`What is ${label}?`} aria-describedby={id}>
        <Info aria-hidden="true" />
      </button>
      <span role="tooltip" id={id} className="info-tip-bubble">
        {concepts[concept]}
      </span>
    </span>
  )
}
