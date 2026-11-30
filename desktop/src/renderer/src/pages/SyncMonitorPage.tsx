import { useCallback, useEffect, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { Pause, Play, RefreshCw } from 'lucide-react'
import { api, EngineError, errorMessage } from '../lib/api'
import { useSync } from '../lib/sync'
import { useAsync } from '../lib/useAsync'
import { fmt } from '../lib/format'
import { Badge, Button, Card, Empty, Field, LoadError, Loading, Notice, Progress, useDialogs } from '../components/ui'
import { LogView } from './SyncRunPage'

type TallyStatus = 'RunningWithCompany' | 'RunningNoCompany' | 'NotRunning' | 'Error'

interface TallyCheck {
  status: TallyStatus
  companyName: string | null
  message: string | null
  checkedAt: string
}

interface EntityRow {
  entityName: string
  lastSync: string | null
  recordsSynced: number
  syncStatus: 'RUNNING' | 'SUCCESS' | 'ERROR' | string
}

interface SyncMetadata {
  sqlMetadataAvailable: boolean
  totalRecords: number
  lastSuccessfulSync: string | null
  entities: EntityRow[]
}

const MODES = ['Auto', 'Safe', 'Aggressive'] as const
type Mode = (typeof MODES)[number]
const BATCH_SIZES = [10, 25, 50, 100, 150] as const
const DELAYS_MS = [1000, 2000, 3000, 5000, 10000] as const

type Tone = 'ok' | 'warn' | 'danger' | 'info'

function healthTone(health: string | undefined): Tone | undefined {
  if (health === 'Stable') return 'ok'
  if (health === 'Slow') return 'warn'
  if (health === 'Overloaded') return 'danger'
  return undefined
}

function entityTone(status: string): Tone | undefined {
  if (status === 'RUNNING') return 'info'
  if (status === 'SUCCESS') return 'ok'
  if (status === 'ERROR') return 'danger'
  return undefined
}

function shortDateTime(value: string | null): string {
  if (!value) return 'Never'
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) return 'Never'
  return d.toLocaleString('en-IN', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit', hour12: false })
}

export default function SyncMonitorPage() {
  const dialogs = useDialogs()
  const navigate = useNavigate()
  const { state, logs, lastResult, acknowledgeResult } = useSync()

  const [mode, setMode] = useState<Mode>('Auto')
  const [batchSize, setBatchSize] = useState<number>(100)
  const [delayMs, setDelayMs] = useState<number>(3000)
  const [starting, setStarting] = useState(false)

  const tally = useAsync(() => api.post<TallyCheck>('/monitoring/tally-status', { addLog: false }), [])
  const metadata = useAsync(() => api.get<SyncMetadata>('/monitoring/sync-metadata'), [])

  const reloadTally = tally.reload
  const reloadMetadata = metadata.reload
  const refresh = useCallback((): void => {
    reloadTally()
    reloadMetadata()
  }, [reloadTally, reloadMetadata])

  // A sync finished (started here or elsewhere): re-read the per-entity results.
  useEffect(() => {
    if (!lastResult) return
    const result = lastResult
    acknowledgeResult()
    reloadMetadata()
    if (result.outcome === 'ignored') {
      void dialogs.alert('Sync Already Active', result.message ?? 'A synchronization is already running for this organization.')
    }
  }, [lastResult, acknowledgeResult, reloadMetadata, dialogs])

  const applySetting = async (setting: { syncMode?: Mode; batchSize?: number; interBatchDelayMs?: number }): Promise<void> => {
    try {
      await api.put('/monitoring/sync-settings', setting)
    } catch (e) {
      await dialogs.alert('Could not change the setting', errorMessage(e), 'danger')
    }
  }

  const start = async (): Promise<void> => {
    setStarting(true)
    try {
      await api.post('/monitoring/sync-start', { syncMode: mode, batchSize, interBatchDelayMs: delayMs })
    } catch (e) {
      // 402: the licence has expired. Say so plainly and offer the way to fix it.
      if (e instanceof EngineError && e.status === 402) {
        const renew = await dialogs.confirm('Licence expired', e.message, { yes: 'Open Subscription', no: 'Close' })
        if (renew) navigate('/subscription')
      } else {
        await dialogs.alert('Could not start the sync', errorMessage(e), 'warn')
      }
    } finally {
      setStarting(false)
    }
  }

  const pauseOrResume = async (): Promise<void> => {
    try {
      await api.post(state?.isPaused ? '/sync/resume' : '/sync/pause')
    } catch (e) {
      await dialogs.alert('Action failed', errorMessage(e), 'danger')
    }
  }

  const syncing = state?.isSyncing ?? false
  const health = state?.tallyHealth || 'Unknown'

  const tallyView =
    tally.data?.status === 'RunningWithCompany'
      ? { dot: 'ok', text: 'Connected' }
      : tally.data?.status === 'RunningNoCompany'
        ? { dot: 'warn', text: 'No company open' }
        : tally.data?.status === 'Error'
          ? { dot: 'danger', text: 'Check failed' }
          : { dot: 'danger', text: 'Not running' }

  const entities = metadata.data?.entities ?? []

  return (
    <div className="page">
      <div className="row wrap between">
        <div>
          <h1>Sync Health Monitor</h1>
          <span className="mono muted">
            Mode: {state?.syncMode ?? mode} | Progress: {Math.round(state?.progressPercent ?? 0)}%
          </span>
        </div>
        <Button onClick={refresh} disabled={tally.loading || metadata.loading}><RefreshCw />Refresh</Button>
      </div>

      {state?.status === 'Failed' && state.failureReason && (
        <Notice tone="danger"><strong>Last sync failed.</strong> {state.failureReason}</Notice>
      )}

      <Card>
        <div className="row wrap between" style={{ alignItems: 'flex-end' }}>
          <div className="row wrap" style={{ alignItems: 'flex-start', gap: 20 }}>
            <div style={{ width: 150 }}>
              <Field label="Sync mode" hint="Auto adapts; Safe uses a fixed batch and delay; Aggressive uses large chunks.">
                <select
                  className="select"
                  value={mode}
                  onChange={(e) => {
                    const next = e.target.value as Mode
                    setMode(next)
                    void applySetting({ syncMode: next })
                  }}
                >
                  {MODES.map((m) => <option key={m}>{m}</option>)}
                </select>
              </Field>
            </div>
            <div style={{ width: 150 }}>
              <Field label="Batch size" hint="Vouchers per chunk in Safe mode.">
                <select
                  className="select"
                  value={batchSize}
                  onChange={(e) => {
                    const next = Number(e.target.value)
                    setBatchSize(next)
                    void applySetting({ batchSize: next })
                  }}
                >
                  {BATCH_SIZES.map((b) => <option key={b} value={b}>{b}</option>)}
                </select>
              </Field>
            </div>
            {mode === 'Safe' && (
              <div style={{ width: 190 }}>
                <Field label="Delay between batches" hint="Gives Tally breathing room.">
                  <select
                    className="select"
                    value={delayMs}
                    onChange={(e) => {
                      const next = Number(e.target.value)
                      setDelayMs(next)
                      void applySetting({ interBatchDelayMs: next })
                    }}
                  >
                    {DELAYS_MS.map((d) => <option key={d} value={d}>{d / 1000} s</option>)}
                  </select>
                </Field>
              </div>
            )}
          </div>
          <div className="row">
            <span className="label">Tally health</span>
            <Badge tone={healthTone(state?.tallyHealth)}>{health}</Badge>
          </div>
        </div>
      </Card>

      <div className="grid cols-4">
        <div className="card stat">
          <span className="label muted">Tally</span>
          {tally.loading ? (
            <span className="row"><span className="spinner" /><span className="muted">Checking…</span></span>
          ) : tally.error ? (
            <>
              <span className="row"><span className="dot danger" /><span className="value">Check failed</span></span>
              <span className="small muted">{tally.error}</span>
              <div><Button size="small" onClick={reloadTally}>Try again</Button></div>
            </>
          ) : (
            <>
              <span className="row"><span className={`dot ${tallyView.dot}`} /><span className="value">{tallyView.text}</span></span>
              {tally.data?.companyName && <span className="small muted">{tally.data.companyName}</span>}
              <span className="small" style={{ fontWeight: 600 }}>Health: {health}</span>
              {tally.data?.message && <span className="small muted">{tally.data.message}</span>}
            </>
          )}
        </div>

        <div className="card stat">
          <span className="label muted">Sync engine</span>
          <span className="value">{state?.currentStage ?? 'Idle'}</span>
          <span className="small muted" style={{ minHeight: 32 }}>{state?.currentStageDetail}</span>
          {syncing && <Progress thin value={state?.progressPercent ?? 0} indeterminate={state?.isProgressIndeterminate ?? false} />}
          <div className="row wrap between small">
            <strong>{state?.isPaused ? 'Paused' : state?.progressCaption}</strong>
            <span className="muted">{state?.checkpointStatus}</span>
          </div>
        </div>

        <div className="card stat">
          <span className="label muted">Live metrics</span>
          <div className="grid cols-2" style={{ gap: 8 }}>
            <Metric label="Window" value={state && state.liveWindowHours > 0 ? `${Number(state.liveWindowHours.toFixed(1))}h` : '—'} />
            <Metric label="Delay" value={state && state.liveDelayMs > 0 ? `${Number((state.liveDelayMs / 1000).toFixed(1))}s` : '—'} />
            <Metric label="Retries" value={String(state?.liveRetries ?? 0)} />
            <Metric label="Mode" value={state?.syncMode ?? mode} />
          </div>
        </div>

        <div className="card stat">
          <span className="label muted">Last successful run</span>
          {metadata.loading && !metadata.data ? (
            <span className="row"><span className="spinner" /><span className="muted">Loading…</span></span>
          ) : (
            <span className="value">{metadata.error ? '—' : shortDateTime(metadata.data?.lastSuccessfulSync ?? null)}</span>
          )}
          {metadata.data && <span className="small muted">{fmt.int(metadata.data.totalRecords)} records in the last run of each entity</span>}
          <span className="small muted">{state?.lastBatchSummary}</span>
        </div>
      </div>

      <Card title="Entity-wise synchronization status" flush>
        {metadata.loading && !metadata.data ? (
          <Loading label="Reading sync metadata…" />
        ) : metadata.error ? (
          <div style={{ padding: 18 }}><LoadError message={metadata.error} onRetry={reloadMetadata} /></div>
        ) : entities.length === 0 ? (
          <Empty title="No sync history yet">
            {metadata.data?.sqlMetadataAvailable
              ? 'Entities appear here after the first synchronization.'
              : 'Per-entity sync history is kept in a SQL database, and none is configured.'}
          </Empty>
        ) : (
          <div className="table-wrap" style={{ maxHeight: 320 }}>
            <table className="table">
              <thead>
                <tr>
                  <th>Entity type</th>
                  <th>Last sync</th>
                  <th className="num">Records</th>
                  <th>Status</th>
                </tr>
              </thead>
              <tbody>
                {entities.map((e) => (
                  <tr key={e.entityName}>
                    <td style={{ fontWeight: 600 }}>{e.entityName}</td>
                    <td>{e.lastSync ? shortDateTime(e.lastSync) : '—'}</td>
                    <td className="num">{fmt.int(e.recordsSynced)}</td>
                    <td><Badge tone={entityTone(e.syncStatus)}>{e.syncStatus}</Badge></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>

      <Card title="Activity logs" actions={<Badge>REALTIME</Badge>}>
        <LogView logs={logs} height={280} />
      </Card>

      <div className="row end">
        <Button disabled={!syncing} onClick={() => void pauseOrResume()}>
          {state?.isPaused ? <><Play />Resume</> : <><Pause />Pause</>}
        </Button>
        <Button variant="primary" busy={starting} disabled={syncing} onClick={() => void start()} style={{ minWidth: 200 }}>
          {syncing ? 'Syncing…' : 'Start sync'}
        </Button>
      </div>
    </div>
  )
}

function Metric({ label, value }: { label: string; value: string }) {
  return (
    <div>
      <div className="small muted" style={{ fontWeight: 600 }}>{label}</div>
      <div style={{ fontSize: 16, fontWeight: 700 }}>{value}</div>
    </div>
  )
}
