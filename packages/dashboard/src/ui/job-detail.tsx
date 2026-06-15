import type { DashboardJobSummary } from '../domain'
import { formatDateTime, stateTone } from './format'
import { InfoTooltip } from './info-tooltip'

interface JobDetailProps {
  readonly job: DashboardJobSummary
}

export function JobDetail({ job }: JobDetailProps) {
  return (
    <div className="grid detail-grid">
      <section className="panel">
        <div className="panel-header">
          <h2>Job</h2>
          <span className={`status-pill ${stateTone(job.state)}`}>{job.state}</span>
        </div>
        <dl className="definition-list">
          <div>
            <dt>Job id</dt>
            <dd className="mono">{job.jobId}</dd>
          </div>
          <div>
            <dt>Queue</dt>
            <dd>{job.queueName}</dd>
          </div>
          <div>
            <dt>Name</dt>
            <dd>{job.jobName}</dd>
          </div>
          <div>
            <dt>Priority</dt>
            <dd>{job.priority}</dd>
          </div>
          <div>
            <dt>Run at</dt>
            <dd>{formatDateTime(job.runAt)}</dd>
          </div>
          <div>
            <dt>
              <span className="title-row">
                Idempotency
                <InfoTooltip concept="idempotencyKey" label="an idempotency key" />
              </span>
            </dt>
            <dd className="mono">{job.idempotencyKey ?? 'n/a'}</dd>
          </div>
        </dl>
      </section>

      <section className="panel">
        <div className="panel-header">
          <h2>Execution</h2>
          <span className="status-pill info">
            {job.attempt}/{job.maxAttempts}
          </span>
        </div>
        <dl className="definition-list">
          <div>
            <dt>Worker</dt>
            <dd>{job.workerId ?? 'n/a'}</dd>
          </div>
          <div>
            <dt>
              <span className="title-row">
                Lease expires
                <InfoTooltip concept="lease" label="a lease" />
              </span>
            </dt>
            <dd>{formatDateTime(job.leaseExpiresAt)}</dd>
          </div>
          <div>
            <dt>
              <span className="title-row">
                Heartbeat
                <InfoTooltip concept="heartbeat" label="a heartbeat" />
              </span>
            </dt>
            <dd>{formatDateTime(job.lastHeartbeatAt)}</dd>
          </div>
          <div>
            <dt>Progress</dt>
            <dd>{job.progressPercent === undefined ? 'n/a' : `${job.progressPercent}%`}</dd>
          </div>
          <div>
            <dt>
              <span className="title-row">
                Retry delay
                <InfoTooltip concept="retryPolicy" label="the retry policy" />
              </span>
            </dt>
            <dd>{job.retryPolicy.delayMs} ms</dd>
          </div>
          <div>
            <dt>Backoff</dt>
            <dd>{job.retryPolicy.backoff}</dd>
          </div>
        </dl>
      </section>

      <section className="panel">
        <div className="panel-header">
          <h2>Payload</h2>
          <span className="muted">preview</span>
        </div>
        <pre className="code-block">{job.payloadPreview ?? 'n/a'}</pre>
      </section>

      <section className="panel">
        <div className="panel-header">
          <h2>Attempts</h2>
          <span className="muted">{job.attempts.length} records</span>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Attempt</th>
                <th>State</th>
                <th>Started</th>
                <th>Settled</th>
                <th>Worker</th>
                <th>Failure</th>
              </tr>
            </thead>
            <tbody>
              {job.attempts.map((attempt) => (
                <tr key={attempt.attempt}>
                  <td>{attempt.attempt}</td>
                  <td>
                    <span className={`status-pill ${stateTone(attempt.state)}`}>{attempt.state}</span>
                  </td>
                  <td>{formatDateTime(attempt.startedAt)}</td>
                  <td>{formatDateTime(attempt.settledAt)}</td>
                  <td>{attempt.workerId ?? 'n/a'}</td>
                  <td>{attempt.failureMessage ?? 'n/a'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      {job.failureMessage === undefined ? null : (
        <section className="panel danger-panel">
          <div className="panel-header">
            <h2>Failure</h2>
            <span className="status-pill danger">{job.failureKind}</span>
          </div>
          <p>{job.failureMessage}</p>
        </section>
      )}
    </div>
  )
}
