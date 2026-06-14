import {
  AlertTriangle,
  ArchiveX,
  PauseCircle,
  PlayCircle,
  Plus,
  RotateCcw,
  ShieldCheck,
  Siren,
  Trash2,
} from 'lucide-react'
import type { DashboardControls } from '../data/dashboard-store'
import type { DashboardJobSummary, DashboardOpsStatus } from '../domain'

interface ControlPanelProps {
  readonly controls: DashboardControls
  readonly ops: DashboardOpsStatus
  readonly selectedJob?: DashboardJobSummary
  readonly queueName?: string
}

export const isControlDisabled = (
  controls: Pick<DashboardControls, 'pending' | 'readOnly'>,
  key: string,
  enabled = true,
): boolean => !enabled || controls.readOnly || (controls.pending !== undefined && controls.pending !== key)

export function ControlPanel({ controls, ops, selectedJob, queueName }: ControlPanelProps) {
  const terminal = selectedJob?.state === 'completed' || selectedJob?.state === 'failed'
  const selectedQueue = queueName ?? selectedJob?.queueName

  return (
    <div className="panel control-panel">
      <div className="panel-header">
        <h2>Controls</h2>
        {controls.readOnly ? (
          <span className="status-pill warning">
            <ShieldCheck aria-hidden="true" />
            Read-only
          </span>
        ) : (
          <span className="status-pill info">{controls.pending ?? 'Ready'}</span>
        )}
      </div>
      <div className="control-grid">
        {selectedQueue === undefined ? null : (
          <>
            <button
              className="button"
              type="button"
              disabled={isControlDisabled(controls, `pause:${selectedQueue}`, controls.capabilities.pauseResume)}
              title="Pause new claims for this queue"
              onClick={() => void controls.pauseQueue(selectedQueue)}
            >
              <PauseCircle aria-hidden="true" />
              Pause {selectedQueue}
            </button>
            <button
              className="button"
              type="button"
              disabled={isControlDisabled(controls, `resume:${selectedQueue}`, controls.capabilities.pauseResume)}
              title="Resume new claims for this queue"
              onClick={() => void controls.resumeQueue(selectedQueue)}
            >
              <PlayCircle aria-hidden="true" />
              Resume {selectedQueue}
            </button>
          </>
        )}
        {selectedJob === undefined ? null : (
          <>
            <button
              className="button"
              type="button"
              disabled={
                !terminal || isControlDisabled(controls, `replay:${selectedJob.jobId}`, controls.capabilities.replay)
              }
              title="Replay as a new queued job"
              onClick={() => void controls.replayJob(selectedJob.jobId)}
            >
              <RotateCcw aria-hidden="true" />
              Replay
            </button>
            <button
              className="button danger"
              type="button"
              disabled={
                !terminal ||
                isControlDisabled(controls, `delete:${selectedJob.jobId}`, controls.capabilities.deleteTerminal)
              }
              title="Delete this terminal record"
              onClick={() => {
                if (globalThis.confirm(`Delete terminal job ${selectedJob.jobId}?`)) {
                  void controls.deleteTerminalJob(selectedJob.jobId)
                }
              }}
            >
              <Trash2 aria-hidden="true" />
              Delete
            </button>
          </>
        )}
        <button
          className="button"
          type="button"
          disabled={isControlDisabled(controls, 'prune', controls.capabilities.prune)}
          title="Prune terminal demo records"
          onClick={() => void controls.pruneTerminalRecords()}
        >
          <ArchiveX aria-hidden="true" />
          Prune
        </button>
        <button
          className="button"
          type="button"
          disabled={isControlDisabled(controls, `burst:${selectedQueue ?? 'all'}`, controls.capabilities.enqueueBurst)}
          title="Enqueue a demo burst"
          onClick={() => void controls.enqueueBurst(selectedQueue)}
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
            `worker:${ops.workerRunning ? 'stop' : 'start'}`,
            controls.capabilities.workerToggle,
          )}
          title={ops.workerRunning ? 'Stop demo workers' : 'Start demo workers'}
          onClick={() => void controls.setWorkerRunning(!ops.workerRunning)}
        >
          {ops.workerRunning ? <PauseCircle aria-hidden="true" /> : <PlayCircle aria-hidden="true" />}
          {ops.workerRunning ? 'Stop workers' : 'Start workers'}
        </button>
        <button
          className="button danger"
          type="button"
          disabled={isControlDisabled(controls, 'reset', controls.capabilities.reset)}
          title="Reset demo data"
          onClick={() => {
            if (globalThis.confirm('Reset dashboard demo data?')) {
              void controls.resetDemoData()
            }
          }}
        >
          <AlertTriangle aria-hidden="true" />
          Reset
        </button>
      </div>
      {controls.message === undefined ? null : <p className="control-message">{controls.message}</p>}
    </div>
  )
}
