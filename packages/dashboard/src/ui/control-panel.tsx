import { type ReactNode, useState } from 'react'
import { ArchiveX, PauseCircle, PlayCircle, Plus, RotateCcw, ShieldCheck, Siren, Trash2 } from 'lucide-react'
import type { DashboardControls } from '../data/dashboard-store'
import type { DashboardJobSummary, DashboardOpsStatus } from '../domain'

export const isControlDisabled = (
  controls: Pick<DashboardControls, 'pending' | 'readOnly'>,
  _key: string,
  enabled = true,
): boolean => !enabled || controls.readOnly || controls.pending !== undefined

function ControlStatus({ controls }: { readonly controls: Pick<DashboardControls, 'pending' | 'readOnly'> }) {
  if (controls.readOnly) {
    return (
      <span className="status-pill warning">
        <ShieldCheck aria-hidden="true" />
        Read-only
      </span>
    )
  }
  return <span className="status-pill info">{controls.pending ?? 'Ready'}</span>
}

interface ConfirmButtonProps {
  readonly label: string
  readonly icon: ReactNode
  readonly prompt: string
  readonly confirmLabel: string
  readonly title: string
  readonly disabled: boolean
  readonly onConfirm: () => void
}

// Inline two-step confirm: the destructive action arms in place and reveals a
// full-width confirm bar, replacing the browser confirm() dialog with an
// affordance that matches the rest of the panel.
function ConfirmButton({ label, icon, prompt, confirmLabel, title, disabled, onConfirm }: ConfirmButtonProps) {
  const [armed, setArmed] = useState(false)

  if (!armed) {
    return (
      <button className="button danger" type="button" disabled={disabled} title={title} onClick={() => setArmed(true)}>
        {icon}
        {label}
      </button>
    )
  }

  return (
    <div className="confirm-bar" role="group" aria-label={prompt}>
      <span>{prompt}</span>
      <span className="confirm-bar-actions">
        <button
          className="button danger"
          type="button"
          disabled={disabled}
          onClick={() => {
            setArmed(false)
            onConfirm()
          }}
        >
          {confirmLabel}
        </button>
        <button className="button" type="button" onClick={() => setArmed(false)}>
          Cancel
        </button>
      </span>
    </div>
  )
}

// Replay and delete for a single terminal job. Lives on the job detail page,
// the only surface where a job is selected.
export function JobControls({
  controls,
  job,
}: {
  readonly controls: DashboardControls
  readonly job: DashboardJobSummary
}) {
  const terminal = job.state === 'completed' || job.state === 'failed'

  return (
    <div className="panel control-panel">
      <div className="panel-header">
        <h2>Job controls</h2>
        <ControlStatus controls={controls} />
      </div>
      <div className="control-grid">
        <button
          className="button"
          type="button"
          disabled={!terminal || isControlDisabled(controls, `replay:${job.jobId}`, controls.capabilities.replay)}
          title="Replay as a new queued job"
          onClick={() => void controls.replayJob(job.jobId)}
        >
          <RotateCcw aria-hidden="true" />
          Replay
        </button>
        <ConfirmButton
          label="Delete"
          icon={<Trash2 aria-hidden="true" />}
          prompt={`Delete terminal job ${job.jobId}?`}
          confirmLabel="Confirm delete"
          title="Delete this terminal record"
          disabled={
            !terminal || isControlDisabled(controls, `delete:${job.jobId}`, controls.capabilities.deleteTerminal)
          }
          onConfirm={() => void controls.deleteTerminalJob(job.jobId)}
        />
      </div>
      {terminal ? null : (
        <p className="control-message">Replay and delete become available once this job reaches a terminal state.</p>
      )}
      {controls.message === undefined ? null : <p className="control-message">{controls.message}</p>}
    </div>
  )
}

// Retention plus the demo/stress harness. Lives on the Postgres Ops page, which
// already owns schema, migration, and retention status.
export function OpsControls({
  controls,
  ops,
}: {
  readonly controls: DashboardControls
  readonly ops: DashboardOpsStatus
}) {
  const workersRunning = ops.workerRunning === true

  return (
    <div className="panel control-panel">
      <div className="panel-header">
        <h2>Maintenance &amp; demo</h2>
        <ControlStatus controls={controls} />
      </div>

      <div className="control-section">
        <span className="control-section-label">Retention</span>
        <div className="control-grid">
          <button
            className="button"
            type="button"
            disabled={isControlDisabled(controls, 'prune', controls.capabilities.prune)}
            title="Prune terminal records per the retention policy"
            onClick={() => void controls.pruneTerminalRecords()}
          >
            <ArchiveX aria-hidden="true" />
            Prune
          </button>
        </div>
      </div>

      <div className="control-section">
        <span className="control-section-label">Demo &amp; stress</span>
        <div className="control-grid">
          <button
            className="button"
            type="button"
            disabled={isControlDisabled(controls, 'burst:all', controls.capabilities.enqueueBurst)}
            title="Enqueue a demo burst"
            onClick={() => void controls.enqueueBurst()}
          >
            <Plus aria-hidden="true" />
            Burst
          </button>
          <button
            className="button"
            type="button"
            disabled={isControlDisabled(controls, 'inject-failures', controls.capabilities.injectFailures)}
            title="Inject demo failures"
            onClick={() => void controls.injectFailures()}
          >
            <Siren aria-hidden="true" />
            Failures
          </button>
          <button
            className="button"
            type="button"
            disabled={isControlDisabled(controls, 'long-running', controls.capabilities.longRunningJob)}
            title="Start a long-running demo job"
            onClick={() => void controls.startLongRunningJob()}
          >
            <PlayCircle aria-hidden="true" />
            Long job
          </button>
          <button
            className="button"
            type="button"
            disabled={isControlDisabled(
              controls,
              `worker:${workersRunning ? 'stop' : 'start'}`,
              controls.capabilities.workerToggle,
            )}
            title={workersRunning ? 'Stop demo workers' : 'Start demo workers'}
            onClick={() => void controls.setWorkerRunning(!workersRunning)}
          >
            {workersRunning ? <PauseCircle aria-hidden="true" /> : <PlayCircle aria-hidden="true" />}
            {workersRunning ? 'Stop workers' : 'Start workers'}
          </button>
          <ConfirmButton
            label="Reset"
            icon={<RotateCcw aria-hidden="true" />}
            prompt="Reset all dashboard demo data?"
            confirmLabel="Confirm reset"
            title="Reset demo data"
            disabled={isControlDisabled(controls, 'reset', controls.capabilities.reset)}
            onConfirm={() => void controls.resetDemoData()}
          />
        </div>
      </div>

      {controls.message === undefined ? null : <p className="control-message">{controls.message}</p>}
    </div>
  )
}
