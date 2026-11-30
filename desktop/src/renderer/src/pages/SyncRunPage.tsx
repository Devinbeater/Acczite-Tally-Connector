import { useEffect, useRef, useState } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { Maximize2, Pause, Play, Square } from 'lucide-react'
import { api, errorMessage } from '../lib/api'
import { useSync, type SyncLog } from '../lib/sync'
import { fmt, toInputDate } from '../lib/format'
import { Badge, Button, Card, Field, Modal, Notice, Progress, Stat, useDialogs } from '../components/ui'
import { SyncBlockedNotice, useLicenceRefusal, useSyncBlocked } from '../components/LicenceGate'
import type { SyncRunSelection } from './TallySyncPage'

const MODES = ['Auto', 'Delta', 'Full'] as const

export default function SyncRunPage() {
  const navigate = useNavigate()
  const location = useLocation()
  const dialogs = useDialogs()
  const { state, logs, lastResult, acknowledgeResult } = useSync()
  const selection = (location.state as SyncRunSelection | null) ?? { collections: [], tables: [] }

  const [from, setFrom] = useState('2024-01-01')
  const [to, setTo] = useState(toInputDate(new Date()))
  const [mode, setMode] = useState<(typeof MODES)[number]>('Auto')
  const [starting, setStarting] = useState(false)
  const [showLogs, setShowLogs] = useState(false)
  const blocked = useSyncBlocked()
  const explainRefusal = useLicenceRefusal()

  // Report the outcome of a manual sync once, wherever it finishes.
  useEffect(() => {
    if (!lastResult) return
    const r = lastResult
    acknowledgeResult()
    switch (r.outcome) {
      case 'completed':
        void dialogs.alert('Synchronization Complete', `${fmt.int(r.totalRecordsSynced)} records synced at ${r.vouchersPerSecond} vouchers/sec.`, 'ok')
        break
      case 'empty':
        void dialogs.alert('Sync Finished', r.message ?? 'Tally reported no new records to sync for this range.')
        break
      case 'cancelled':
        void dialogs.alert('Sync Cancelled', r.message ?? 'Synchronization was cancelled before completion.')
        break
      case 'ignored':
        void dialogs.alert('Sync Already Active', r.message ?? 'A synchronization cycle is already running.', 'warn')
        break
      case 'failed':
        void dialogs.alert('Synchronization Failed', `Synchronization failed.\n\n${r.message ?? ''}`, 'warn')
        break
      default:
        void dialogs.alert('Execution Error', `An unexpected error occurred while running the sync.\n\n${r.message ?? ''}`, 'danger')
    }
  }, [lastResult, acknowledgeResult, dialogs])

  const start = async (): Promise<void> => {
    if (from && to && from > to) {
      await dialogs.alert('Check the dates', 'The start date is after the end date.', 'warn')
      return
    }
    setStarting(true)
    try {
      await api.post('/sync/start', {
        // Whole days in local time: from the start of the first day to the end of the last.
        fromDate: from ? new Date(`${from}T00:00:00`).toISOString() : null,
        toDate: to ? new Date(`${to}T23:59:59`).toISOString() : null,
        mode,
        collections: selection.collections
      })
    } catch (e) {
      if (!(await explainRefusal(e))) await dialogs.alert('Could not start', errorMessage(e), 'warn')
    } finally {
      setStarting(false)
    }
  }

  const act = async (path: string): Promise<void> => {
    try {
      await api.post(path)
    } catch (e) {
      await dialogs.alert('Action failed', errorMessage(e), 'danger')
    }
  }

  const setContinuous = async (enabled: boolean): Promise<void> => {
    try {
      await api.put('/sync/continuous', { enabled })
    } catch (e) {
      if (!(await explainRefusal(e))) await dialogs.alert('Could not change continuous sync', errorMessage(e), 'danger')
    }
  }

  const syncing = state?.isSyncing ?? false
  const status = state?.status ?? 'Idle'
  const statusTone = status === 'Running' ? 'info' : status === 'Success' ? 'ok' : status === 'Failed' ? 'danger' : status === 'Cancelled' ? 'warn' : undefined

  return (
    <div className="page">
      <SyncBlockedNotice />
      {status === 'Failed' && state?.failureReason && (
        <Notice tone="danger"><strong>Last sync failed.</strong> {state.failureReason}</Notice>
      )}
      {state?.circuitOpen && (
        <Notice tone="warn">
          Tally stopped responding, so requests are paused for {state.circuitCooldownSeconds}s to let it recover.
        </Notice>
      )}

      <div className="grid" style={{ gridTemplateColumns: 'minmax(280px, 360px) minmax(0, 1fr)' }}>
        <Card title="Sync settings">
          <div className="stack">
            <div className="grid cols-2">
              <Field label="From">
                <input className="input" type="date" value={from} max={to || undefined} onChange={(e) => setFrom(e.target.value)} disabled={syncing} />
              </Field>
              <Field label="To">
                <input className="input" type="date" value={to} min={from || undefined} onChange={(e) => setTo(e.target.value)} disabled={syncing} />
              </Field>
            </div>
            <Field label="Mode" hint="Auto picks delta or full for you.">
              <select className="select" value={mode} onChange={(e) => setMode(e.target.value as (typeof MODES)[number])} disabled={syncing}>
                {MODES.map((m) => <option key={m}>{m}</option>)}
              </select>
            </Field>

            <label className="switch">
              <input type="checkbox" checked={state?.isContinuous ?? false} disabled={blocked && !state?.isContinuous} onChange={(e) => void setContinuous(e.target.checked)} />
              Continuous background sync
            </label>

            <div>
              <span className="label">Tally collections</span>
              <div className="small">
                {selection.collections.length > 0 ? selection.collections.join(', ') : 'All detected accounting collections'}
              </div>
            </div>
            <div>
              <span className="label">Database tables</span>
              <div className="small">{selection.tables.length > 0 ? selection.tables.join(', ') : 'Full organization dataset'}</div>
            </div>

            <div className="row wrap">
              <Button variant="primary" busy={starting} disabled={syncing || blocked} onClick={() => void start()}>
                <Play />{syncing ? 'Sync running…' : 'Start sync'}
              </Button>
              {syncing && (
                state?.isPaused
                  ? <Button onClick={() => void act('/sync/resume')}><Play />Resume</Button>
                  : <Button onClick={() => void act('/sync/pause')}><Pause />Pause</Button>
              )}
              {syncing && <Button variant="danger" onClick={() => void act('/sync/cancel')}><Square />Cancel</Button>}
            </div>
            <Button variant="ghost" size="small" onClick={() => navigate('/sync')}>Change selection</Button>
          </div>
        </Card>

        <div className="stack">
          <Card title="Progress" actions={<Badge tone={statusTone}>{state?.isPaused ? 'PAUSED' : status.toUpperCase()}</Badge>}>
            <div className="stack">
              <div>
                <strong>{state?.currentStage ?? 'Idle'}</strong>
                <div className="muted">{state?.currentStageDetail}</div>
              </div>
              <Progress value={state?.progressPercent ?? 0} indeterminate={syncing && (state?.isProgressIndeterminate ?? false)} />
              <span className="small muted">{state?.progressCaption}</span>
            </div>
          </Card>

          <div className="grid auto">
            <Stat label="Fetched" value={fmt.int(state?.fetchedCount)} />
            <Stat label="Saved" value={fmt.int(state?.savedCount)} />
            <Stat label="Skipped" value={fmt.int(state?.skippedCount)} />
            <Stat label="Rate" value={`${state?.vouchersPerSecond ?? 0} /sec`} />
            <Stat label="Engine memory" value={state?.memoryUsage || '—'} />
            <Stat label="Last activity" value={state?.lastBackgroundSync ? fmt.time(state.lastBackgroundSync) : 'Never'} />
          </div>
        </div>
      </div>

      <Card title="Live log" actions={<Button size="small" onClick={() => setShowLogs(true)}><Maximize2 />Expand</Button>}>
        <LogView logs={logs} height={260} />
      </Card>

      {showLogs && (
        <Modal title="Sync log" wide onClose={() => setShowLogs(false)} footer={<Button variant="primary" onClick={() => setShowLogs(false)}>Close</Button>}>
          <LogView logs={logs} height="100%" />
        </Modal>
      )}
    </div>
  )
}

/** Console-style log that follows new lines unless the reader has scrolled up. */
export function LogView({ logs, height }: { logs: SyncLog[]; height: number | string }) {
  const ref = useRef<HTMLDivElement>(null)
  const pinned = useRef(true)

  useEffect(() => {
    const el = ref.current
    if (el && pinned.current) el.scrollTop = el.scrollHeight
  }, [logs])

  return (
    <div
      ref={ref}
      className="log"
      style={{ height }}
      onScroll={(e) => {
        const el = e.currentTarget
        pinned.current = el.scrollHeight - el.scrollTop - el.clientHeight < 40
      }}
    >
      {logs.length === 0
        ? <span className="t">No log entries yet.</span>
        : logs.map((l, i) => (
            <div key={i} className={l.level.toUpperCase()}>
              <span className="t">[{fmt.time(l.timestamp)}] {l.module.padEnd(12)} </span>
              {l.level}: {l.message}
            </div>
          ))}
    </div>
  )
}
