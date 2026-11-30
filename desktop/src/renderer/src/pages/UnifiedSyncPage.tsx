import { useCallback, useEffect, useRef, useState, type ReactNode } from 'react'
import { useNavigate } from 'react-router-dom'
import { ArrowRight, Cloud, RefreshCw } from 'lucide-react'
import { api, errorMessage, rpc } from '../lib/api'
import { useSession } from '../lib/session'
import { fmt } from '../lib/format'
import { Button, Card, Empty, Spinner } from '../components/ui'

type TallyStatus = 'RunningWithCompany' | 'RunningNoCompany' | 'NotRunning' | 'Error'

interface TallyCheck {
  status: TallyStatus
  companyName: string | null
  message: string | null
  checkedAt: string
}

interface IntegrationHealth {
  pendingCount: number
  failedCount: number
  lastSync: string | null
}

// Models/Integration/MernIntegrationModels.cs (only the fields this screen uses)
interface MernProduct { mernId: string | null; tallyStockItemName: string | null }
interface MernEmployee { mernId: string | null; tallyEmployeeName: string | null }
interface MernAttendance { mernId: string | null }

type LogCategory = 'System' | 'MERN'

interface LogEntry {
  id: number
  timestamp: Date
  message: string
  category: LogCategory
}

const TALLY_VIEW: Record<TallyStatus, { dot: string; text: string; color: string }> = {
  RunningWithCompany: { dot: 'ok', text: 'Connected', color: 'var(--ok)' },
  RunningNoCompany: { dot: 'warn', text: 'No company open', color: 'var(--warn)' },
  NotRunning: { dot: 'danger', text: 'Not running', color: 'var(--danger)' },
  Error: { dot: 'danger', text: 'Check failed', color: 'var(--danger)' }
}

export default function UnifiedSyncPage() {
  const navigate = useNavigate()
  const { session } = useSession()

  // ── Page log, newest first (the WPF page kept its own list, separate from the engine log) ──
  const nextId = useRef(1)
  const [log, setLog] = useState<LogEntry[]>(() => [
    { id: 0, timestamp: new Date(), message: 'Ready to sync enterprise data.', category: 'System' }
  ])
  const addLog = useCallback((message: string, category: LogCategory): void => {
    setLog((prev) => [{ id: nextId.current++, timestamp: new Date(), message, category }, ...prev].slice(0, 500))
  }, [])

  // ── Tally status ──
  const [tally, setTally] = useState<TallyCheck | null>(null)
  const [tallyError, setTallyError] = useState<string | null>(null)
  const [tallyLoading, setTallyLoading] = useState(true)

  const checkTally = useCallback(async (): Promise<void> => {
    setTallyLoading(true)
    try {
      setTally(await api.post<TallyCheck>('/monitoring/tally-status', { addLog: false }))
      setTallyError(null)
    } catch (e) {
      setTallyError(errorMessage(e))
    } finally {
      setTallyLoading(false)
    }
  }, [])

  // ── Integration health ──
  const [health, setHealth] = useState<IntegrationHealth | null>(null)
  const [healthError, setHealthError] = useState<string | null>(null)
  const [healthLoading, setHealthLoading] = useState(true)

  const loadHealth = useCallback(async (): Promise<void> => {
    setHealthLoading(true)
    try {
      setHealth(await api.get<IntegrationHealth>('/monitoring/integration-health'))
      setHealthError(null)
      addLog('Integration health metrics refreshed.', 'System')
    } catch (e) {
      const message = errorMessage(e)
      setHealthError(message)
      addLog(`Health check failed: ${message}`, 'System')
    } finally {
      setHealthLoading(false)
    }
  }, [addLog])

  const loaded = useRef(false)
  useEffect(() => {
    if (loaded.current) return
    loaded.current = true
    void checkTally()
    void loadHealth()
  }, [checkTally, loadHealth])

  // ── Cloud sync (UnifiedSyncPage.SyncCloud_Click) ──
  const [cloudBusy, setCloudBusy] = useState<string | null>(null)

  const syncCloud = async (): Promise<void> => {
    setCloudBusy('Syncing with the cloud…')
    addLog('Pulling HR and inventory masters from the cloud…', 'MERN')
    try {
      addLog('Syncing products…', 'MERN')
      const products = await rpc<MernProduct[]>('MernIntegrationService', 'SyncProductsAsync')
      addLog(`Found ${fmt.int(products.length)} products in the cloud.`, 'MERN')
      for (const [i, p] of products.entries()) {
        setCloudBusy(`Linking products (${i + 1} of ${products.length})…`)
        await rpc('EntityMappingService', 'LinkProductAsync', { mernId: p.mernId, tallyStockItemName: p.tallyStockItemName })
      }

      setCloudBusy('Syncing employees…')
      addLog('Syncing employees…', 'MERN')
      const employees = await rpc<MernEmployee[]>('MernIntegrationService', 'SyncEmployeesAsync')
      addLog(`Found ${fmt.int(employees.length)} employees in the cloud.`, 'MERN')
      for (const [i, emp] of employees.entries()) {
        setCloudBusy(`Linking employees (${i + 1} of ${employees.length})…`)
        await rpc('EntityMappingService', 'LinkEmployeeAsync', { mernId: emp.mernId, tallyEmployeeName: emp.tallyEmployeeName })
      }

      setCloudBusy('Syncing attendance…')
      addLog('Syncing attendance…', 'MERN')
      const from = new Date(Date.now() - 7 * 24 * 60 * 60 * 1000)
      const attendance = await rpc<MernAttendance[]>('MernIntegrationService', 'SyncAttendanceAsync', { fromDate: from.toISOString() })
      addLog(`Fetched ${fmt.int(attendance.length)} attendance records.`, 'MERN')

      addLog('Cloud sync finished.', 'MERN')
    } catch (e) {
      addLog(`Error: ${errorMessage(e)}`, 'System')
    } finally {
      setCloudBusy(null)
    }
  }

  const tallyView = tally ? TALLY_VIEW[tally.status] ?? TALLY_VIEW.Error : null
  const dbConnected = session?.isDatabaseConnected ?? false

  return (
    <div className="page fill">
      <div>
        <h1>Enterprise Integration Hub</h1>
        <span className="muted">Cross-platform data synchronization (Tally, Acczite cloud and the local warehouse database)</span>
      </div>

      <div className="grid cols-4">
        <HubCard
          title="Tally"
          status={
            tallyLoading
              ? <StatusLine dot="warn" text="Checking…" />
              : tallyError
                ? <StatusLine dot="danger" text="Check failed" color="var(--danger)" />
                : tallyView && <StatusLine dot={tallyView.dot} text={tallyView.text} color={tallyView.color} />
          }
          description={
            tallyError ?? tally?.message ?? (tally?.companyName ? `Company: ${tally.companyName}. ` : '') + 'Accounting masters and financial vouchers.'
          }
        >
          <div className="row wrap">
            <Button variant="primary" onClick={() => navigate('/sync')}>Sync accounting<ArrowRight /></Button>
            <Button onClick={() => void checkTally()} disabled={tallyLoading}><RefreshCw />Check</Button>
          </div>
        </HubCard>

        <HubCard title="Acczite cloud" description="HR, payroll and admin product masters.">
          <Button variant="primary" block busy={cloudBusy !== null} onClick={() => void syncCloud()}><Cloud />Sync cloud data</Button>
        </HubCard>

        <HubCard
          title="Warehouse database"
          status={
            <StatusLine
              dot={dbConnected ? 'ok' : 'danger'}
              text={dbConnected ? `Connected${session?.databaseType ? ` (${session.databaseType})` : ''}` : 'Not connected'}
              color={dbConnected ? 'var(--ok)' : 'var(--danger)'}
            />
          }
          description="Cross-mapping of IDs between Tally and the cloud."
        >
          <div className="row wrap">
            <Button variant="primary" onClick={() => navigate('/mapping-review')}>Review pending mappings</Button>
            {!dbConnected && <Button onClick={() => navigate('/database')}>Database settings</Button>}
          </div>
        </HubCard>

        <HubCard title="Integration health">
          {healthError ? (
            <span className="small" style={{ color: 'var(--danger)' }}>{healthError}</span>
          ) : (
            <div className="stack" style={{ gap: 8 }}>
              <HealthRow label="Event queue" value={health ? `${fmt.int(health.pendingCount)} pending` : '—'} color="var(--teal)" />
              <HealthRow label="Failed events" value={health ? fmt.int(health.failedCount) : '—'} color={health && health.failedCount > 0 ? 'var(--danger)' : undefined} />
              <HealthRow label="Last sync" value={health ? (health.lastSync ? fmt.dateTime(health.lastSync) : 'Never') : '—'} />
            </div>
          )}
          <Button block busy={healthLoading} onClick={() => void loadHealth()}><RefreshCw />{healthError ? 'Try again' : 'Refresh status'}</Button>
        </HubCard>
      </div>

      {cloudBusy && (
        <div className="notice info" role="status">
          <Spinner />
          <div className="grow">{cloudBusy}</div>
        </div>
      )}

      <Card title="Synchronization log" flush className="grow" style={{ display: 'flex', flexDirection: 'column', minHeight: 220 }}>
        {log.length === 0 ? (
          <Empty title="Nothing logged yet" />
        ) : (
          <div className="table-wrap grow">
            <table className="table">
              <tbody>
                {log.map((entry) => (
                  <tr key={entry.id}>
                    <td className="muted small" style={{ width: 110, whiteSpace: 'nowrap' }}>{fmt.time(entry.timestamp)}</td>
                    <td>{entry.message}</td>
                    <td className="small" style={{ width: 90, textAlign: 'right', fontWeight: 700, color: 'var(--teal)' }}>{entry.category}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Card>
    </div>
  )
}

function HubCard({ title, status, description, children }: {
  title: string
  status?: ReactNode
  description?: string
  children: ReactNode
}) {
  return (
    <Card style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
      <h2>{title}</h2>
      {status}
      {description && <span className="small muted grow">{description}</span>}
      {!description && <span className="grow" />}
      {children}
    </Card>
  )
}

function StatusLine({ dot, text, color }: { dot: string; text: string; color?: string }) {
  return (
    <span className="row" style={{ gap: 8 }}>
      <span className={`dot ${dot}`} />
      <strong style={{ color }}>{text}</strong>
    </span>
  )
}

function HealthRow({ label, value, color }: { label: string; value: string; color?: string }) {
  return (
    <div className="row between">
      <span>{label}</span>
      <strong style={{ color }}>{value}</strong>
    </div>
  )
}
