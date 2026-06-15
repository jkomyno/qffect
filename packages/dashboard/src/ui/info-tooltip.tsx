import { useId } from 'react'
import { Info } from 'lucide-react'
import { concepts, type ConceptKey } from './concepts'

interface InfoTooltipProps {
  readonly concept: ConceptKey
  readonly label: string
}

// Accessible, JS-free concept tooltip: the trigger is a real button reachable by
// keyboard, the bubble is always in the DOM with role="tooltip" so it is wired
// through aria-describedby, and it reveals on hover or focus via CSS only.
export function InfoTooltip({ concept, label }: InfoTooltipProps) {
  const id = useId()
  return (
    <span className="info-tip">
      <button type="button" className="info-tip-trigger" aria-label={`What is ${label}?`} aria-describedby={id}>
        <Info aria-hidden="true" />
      </button>
      <span role="tooltip" id={id} className="info-tip-bubble">
        {concepts[concept]}
      </span>
    </span>
  )
}
