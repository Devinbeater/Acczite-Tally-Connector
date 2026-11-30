import { useCallback, useEffect, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { ArrowRight, Download, RefreshCw } from 'lucide-react'
import { errorMessage, rpc } from '../lib/api'
import { fmt, toInputDate } from '../lib/format'
import { Badge, Button, Card, Empty, LoadError, Loading, Stat, useDialogs } from '../components/ui'

// Models/Analytics/BusinessPulseModels.cs
interface PulseAlert {
  message: string | null
  severity: string | null
  category: string | null
}

interface BusinessPulseStats {
  salesToday: number
  invoicesToday: number
  collectionsToday: number
  totalReceivables: number
  totalPayables: number
  netCashBank: number
  salesGrowth: number
  expenseSpike: number
  topExpenseLedger: string | null
  alerts: PulseAlert[] | null
}

const REFRESH_MS = 30000

function clockText(date: Date): string {
  const day = date.toLocaleDateString('en-IN', { weekday: 'long', day: '2-digit', month: 'long', year: 'numeric' })
  const time = date.toLocaleTimeString('en-IN', { hour: '2-digit', minute: '2-digit', hour12: true })
  return `${day} • ${time}`
}

function isCritical(alert: PulseAlert): boolean {
  return (alert.severity ?? '').toLowerCase() === 'critical'
}

/** Same content as ReportingService.ExportWeeklyReportAsync, built here so the user chooses where to save it. */
function reportText(stats: BusinessPulseStats): string {
  const lines = [
    'ACCZITE 2.0 - WEEKLY BUSINESS PULSE REPORT',
    '===========================================',
    `Generated: ${new Date().toLocaleString('en-IN')}`,
    '',
    `Today's Sales: ₹ ${fmt.num(stats.salesToday)}`,
    `Total Receivables: ₹ ${fmt.num(stats.totalReceivables)}`,
    `Total Payables: ₹ ${fmt.num(stats.totalPayables)}`,
    '',
    'ALERTS & INSIGHTS:',
    ...(stats.alerts ?? []).map((a) => `- [${a.severity ?? ''}] ${a.category ?? ''}: ${a.message ?? ''}`)
  ]
  return lines.join('\r\n') + '\r\n'
}

export default function ExecutiveDashboardPage() {
  const navigate = useNavigate()
  const dialogs = useDialogs()

  const [stats, setStats] = useState<BusinessPulseStats | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [refreshing, setRefreshing] = useState(true)
  const [asOf, setAsOf] = useState(() => new Date())
  const inFlight = useRef(false)

  const load = useCallback(async (): Promise<void> => {
    if (inFlight.current) return
    inFlight.current = true
    setRefreshing(true)
    try {
      setStats(await rpc<BusinessPulseStats>('BusinessPulseService', 'GetDailyPulseAsync'))
      setError(null)
    } catch (e) {
      setError(errorMessage(e))
    } finally {
      inFlight.current = false
      setRefreshing(false)
      setAsOf(new Date())
    }
  }, [])

  useEffect(() => {
    void load()
    const timer = window.setInterval(() => void load(), REFRESH_MS)
    return () => window.clearInterval(timer)
  }, [load])

  const download = async (): Promise<void> => {
    if (!stats) return
    try {
      const date = toInputDate(new Date()).replace(/-/g, '')
      await window.acczite.saveTextFile(`WeeklyReport_${date}.txt`, reportText(stats))
    } catch (e) {
      await dialogs.alert('Export failed', errorMessage(e), 'danger')
    }
  }

  const alerts = stats?.alerts ?? []

  return (
    <div className="page">
      <div className="row wrap between">
        <div>
          <h1>Daily Business Pulse</h1>
          <span className="muted">{clockText(asOf)}</span>
        </div>
        <div className="row">
          <Button onClick={() => void download()} disabled={!stats}><Download />Download report</Button>
          <Button variant="primary" busy={refreshing && stats !== null} onClick={() => void load()}><RefreshCw />Refresh</Button>
        </div>
      </div>

      {error && <LoadError message={`Failed to load Business Pulse. ${error}`} onRetry={() => void load()} />}

      {!stats ? (
        !error && <Loading label="Loading today's numbers…" />
      ) : (
        <>
          <div className="grid cols-3">
            <Stat
              label="Sales today"
              value={<span style={{ color: 'var(--teal)' }}>{fmt.money(stats.salesToday)}</span>}
              hint={`${fmt.int(stats.invoicesToday)} ${stats.invoicesToday === 1 ? 'invoice' : 'invoices'}`}
            />
            <Stat label="Collections today" value={fmt.money(stats.collectionsToday)} hint="Bank and cash receipts" />
            <Stat label="Cash position" value={fmt.money(stats.netCashBank)} hint="Available liquidity" />
          </div>

          <div className="grid cols-2">
            <div className="card stat" style={{ background: 'var(--info-soft)', borderColor: '#bcd4fb' }}>
              <span style={{ fontWeight: 600, color: '#1e3a8a' }}>Receivables (clients owe you)</span>
              <span className="value">{fmt.money(stats.totalReceivables)}</span>
            </div>
            <div className="card stat" style={{ background: 'var(--danger-soft)', borderColor: '#f5c2c2' }}>
              <span style={{ fontWeight: 600, color: '#7f1d1d' }}>Payables (you owe suppliers)</span>
              <span className="value">{fmt.money(stats.totalPayables)}</span>
            </div>
          </div>

          <Card title="Smart insights and alerts">
            {alerts.length === 0 ? (
              <Empty title="Everything looks good">No critical alerts at the moment.</Empty>
            ) : (
              <div>
                {alerts.map((alert, i) => (
                  <div key={i} className="list-item" style={{ padding: '12px 0', gap: 14 }}>
                    <span className={`dot ${isCritical(alert) ? 'danger' : 'warn'}`} />
                    <div className="grow">
                      <div className="small muted" style={{ fontWeight: 700 }}>{alert.category ?? 'General'}</div>
                      <div style={{ fontSize: 15 }}>{alert.message}</div>
                    </div>
                    {alert.severity && <Badge tone={isCritical(alert) ? 'danger' : 'warn'}>{alert.severity}</Badge>}
                  </div>
                ))}
              </div>
            )}
            <div className="row" style={{ justifyContent: 'center', marginTop: 16 }}>
              <Button variant="primary" onClick={() => navigate('/timeline')}>View full activity timeline<ArrowRight /></Button>
            </div>
          </Card>
        </>
      )}
    </div>
  )
}
