import type { DashboardThroughput } from '../domain'
import { InfoTooltip } from './info-tooltip'

const perSecond = (count: number, windowSeconds: number): string =>
  windowSeconds === 0 ? '0.0' : (count / windowSeconds).toFixed(1)

interface ThroughputSummaryProps {
  readonly throughput: DashboardThroughput
}

export function ThroughputSummary({ throughput }: ThroughputSummaryProps) {
  return (
    <section className="throughput" aria-label="Throughput">
      <div className="throughput-head">
        <span className="throughput-label">
          Throughput
          <InfoTooltip concept="throughput" label="throughput" />
        </span>
        <span className="muted">last {throughput.windowSeconds}s</span>
      </div>
      <div className="throughput-stats">
        <div className="throughput-stat">
          <strong>{perSecond(throughput.completed, throughput.windowSeconds)}</strong>
          <span>completed/s</span>
        </div>
        <div className="throughput-stat">
          <strong>{perSecond(throughput.failed, throughput.windowSeconds)}</strong>
          <span>failed/s</span>
        </div>
        <div className="throughput-stat">
          <strong>{(throughput.completed + throughput.failed).toLocaleString()}</strong>
          <span>settled in window</span>
        </div>
      </div>
    </section>
  )
}
