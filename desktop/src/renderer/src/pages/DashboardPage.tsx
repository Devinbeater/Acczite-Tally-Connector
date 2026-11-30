import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { useNavigate } from 'react-router-dom'
import { ArrowLeft, Pause, Play, RefreshCw, Square } from 'lucide-react'
import {
  Area, Bar, BarChart, CartesianGrid, ComposedChart, Line, LineChart, Pie, PieChart, ResponsiveContainer, Tooltip, XAxis, YAxis
} from 'recharts'
import { api, errorMessage, rpc } from '../lib/api'
import { useSession } from '../lib/session'
import { useSync } from '../lib/sync'
import { fmt } from '../lib/format'
import { Button, Card, Empty, LoadError, Loading, Progress, Stat, useDialogs } from '../components/ui'
import { LogView } from './SyncRunPage'

// ── Types (Models/DashboardStats.cs) ─────────────────────────────────────────

interface DailyVoucherVolume { date: string; count: number }
interface GstDistribution { taxType: string; totalAmount: number }
interface InventoryInsight { itemName: string; quantitySold: number }

interface DashboardStats {
  totalVouchers: number
  totalLedgers: number
  stockItemCount: number
  syncedToday: number
  voucherVolumes: DailyVoucherVolume[] | null
  gstDistributions: GstDistribution[] | null
  inventoryInsights: InventoryInsight[] | null
}

type TallyStatus = 'RunningWithCompany' | 'RunningNoCompany' | 'NotRunning' | 'Error'

interface TallyCheck {
  status: TallyStatus
  companyName: string | null
  message: string | null
  checkedAt: string
}

// How often the counts and charts are re-read while the screen is open.
const REFRESH_MS = 5000

// Chart inks. Single-series charts use the app teal; multi-series charts use a
// colour-blind-checked categorical set, assigned by tax type so a colour never changes meaning.
const SERIES = { primary: '#0f766e', blue: '#257de0', orange: '#f47230', aqua: '#00b894', yellow: '#f2a600' } as const
const AXIS = { fontSize: 12, fill: '#6b7280' } as const
const GRID = '#e5e7eb'

function gstColor(taxType: string): string {
  const t = taxType.toUpperCase()
  if (t.includes('CGST')) return SERIES.blue
  if (t.includes('SGST')) return SERIES.orange
  if (t.includes('IGST')) return SERIES.aqua
  return SERIES.yellow
}

function dayLabel(value: string): string {
  const d = new Date(value)
  return Number.isNaN(d.getTime()) ? value : d.toLocaleDateString('en-IN', { month: 'short', day: '2-digit' })
}

const TALLY_VIEW: Record<TallyStatus, { dot: string; headline: string; label: string; color: string }> = {
  RunningWithCompany: { dot: 'ok', headline: 'Sync engine ready', label: 'Running', color: 'var(--ok)' },
  RunningNoCompany: { dot: 'warn', headline: 'Tally is running — open a company', label: 'No company', color: 'var(--warn)' },
  NotRunning: { dot: 'danger', headline: 'Tally not detected', label: 'Offline', color: 'var(--danger)' },
  Error: { dot: 'danger', headline: 'Tally check failed', label: 'Error', color: 'var(--danger)' }
}

export default function DashboardPage() {
  const navigate = useNavigate()
  const dialogs = useDialogs()
  const { session } = useSession()
  const { state, logs } = useSync()

  // ── Counts and chart data (DashboardService.GetStatsAsync), refreshed quietly ──
  const [stats, setStats] = useState<DashboardStats | null>(null)
  const [statsError, setStatsError] = useState<string | null>(null)
  const inFlight = useRef(false)

  const loadStats = useCallback(async (): Promise<void> => {
    if (inFlight.current) return
    inFlight.current = true
    try {
      setStats(await rpc<DashboardStats>('DashboardService', 'GetStatsAsync'))
      setStatsError(null)
    } catch (e) {
      setStatsError(errorMessage(e))
    } finally {
      inFlight.current = false
    }
  }, [])

  useEffect(() => {
    void loadStats()
    const timer = window.setInterval(() => void loadStats(), REFRESH_MS)
    return () => window.clearInterval(timer)
  }, [loadStats])

  // ── Tally status ("Check Now") ──
  const [tally, setTally] = useState<TallyCheck | null>(null)
  const [tallyError, setTallyError] = useState<string | null>(null)
  const [checking, setChecking] = useState(true)

  const checkTally = useCallback(async (addLog: boolean): Promise<void> => {
    setChecking(true)
    try {
      setTally(await api.post<TallyCheck>('/monitoring/tally-status', { addLog }))
      setTallyError(null)
    } catch (e) {
      setTallyError(errorMessage(e))
    } finally {
      setChecking(false)
    }
  }, [])

  useEffect(() => {
    void checkTally(false)
  }, [checkTally])

  const act = async (path: string): Promise<void> => {
    try {
      await api.post(path)
    } catch (e) {
      await dialogs.alert('Action failed', errorMessage(e), 'danger')
    }
  }

  // ── Derived chart data ──
  const volumes = useMemo(() => {
    const rows = [...(stats?.voucherVolumes ?? [])].sort((a, b) => a.date.localeCompare(b.date)).slice(-7)
    return rows.map((v, i) => {
      // Three-day centred rolling mean, as in the WPF "wave" chart.
      const window = rows.slice(Math.max(0, i - 1), Math.min(rows.length, i + 2))
      const mean = window.reduce((sum, w) => sum + w.count, 0) / window.length
      return { day: dayLabel(v.date), count: v.count, mean: Math.round(mean * 10) / 10 }
    })
  }, [stats])

  const gst = useMemo(
    () =>
      [...(stats?.gstDistributions ?? [])]
        .filter((g) => g.totalAmount > 0)
        .sort((a, b) => b.totalAmount - a.totalAmount)
        .map((g) => ({ name: g.taxType || 'Other', value: g.totalAmount, fill: gstColor(g.taxType ?? '') })),
    [stats]
  )
  const gstTotal = gst.reduce((sum, g) => sum + g.value, 0)

  const movers = useMemo(
    () =>
      [...(stats?.inventoryInsights ?? [])]
        .filter((i) => i.itemName && i.itemName.trim() !== '')
        .sort((a, b) => b.quantitySold - a.quantitySold)
        .slice(0, 5),
    [stats]
  )
  const leader = movers[0]?.quantitySold ?? 0

  const view = tally ? TALLY_VIEW[tally.status] ?? TALLY_VIEW.Error : null
  const company = checking
    ? 'Checking…'
    : tally?.status === 'RunningWithCompany'
      ? tally.companyName ?? 'Connected'
      : tally?.status === 'RunningNoCompany'
        ? 'No company open'
        : '—'

  return (
    <div className="page">
      <div>
        <Button variant="ghost" size="small" onClick={() => navigate(-1)}><ArrowLeft />Back</Button>
      </div>

      {state?.isSyncing && (
        <Card title="Synchronization in progress">
          <div className="stack">
            <div>
              <strong>{state.currentStage}</strong>
              <div className="muted">{state.currentStageDetail}</div>
            </div>
            <Progress value={state.progressPercent} indeterminate={state.isProgressIndeterminate} />
            <div className="grid cols-3">
              <Stat label="Synced" value={fmt.int(state.totalRecordsSynced)} />
              <Stat label="Rate" value={`${fmt.int(state.vouchersPerSecond)} /sec`} />
              <Stat label="Memory" value={state.memoryUsage || '—'} />
            </div>
            <span className="small muted">{state.checkpointStatus}</span>
            <div className="row wrap">
              {state.isPaused
                ? <Button onClick={() => void act('/sync/resume')}><Play />Resume</Button>
                : <Button onClick={() => void act('/sync/pause')}><Pause />Pause</Button>}
              <Button variant="danger" onClick={() => void act('/sync/cancel')}><Square />Stop sync</Button>
            </div>
            <details>
              <summary style={{ cursor: 'pointer', fontWeight: 600 }}>Live sync logs</summary>
              <div style={{ marginTop: 8 }}><LogView logs={logs} height={160} /></div>
            </details>
          </div>
        </Card>
      )}

      {statsError && <LoadError message={`Could not load dashboard data. ${statsError}`} onRetry={() => void loadStats()} />}

      <div className="grid cols-4">
        <Stat label="Total vouchers" value={stats ? fmt.int(stats.totalVouchers) : '—'} />
        <Stat label="Total ledgers" value={stats ? fmt.int(stats.totalLedgers) : '—'} />
        <Stat label="Stock items" value={stats ? fmt.int(stats.stockItemCount) : '—'} />
        <Stat label="Today's sync count" value={stats ? fmt.int(stats.syncedToday) : '—'} />
      </div>

      <Card>
        <div className="row wrap between">
          <div className="stack grow">
            <div className="row">
              <span className={`dot ${checking ? 'warn' : view?.dot ?? 'danger'}`} />
              <strong style={{ fontSize: 15 }}>
                {checking ? 'Checking…' : tallyError ? 'Tally status could not be checked' : view?.headline}
              </strong>
            </div>
            <div className="row wrap" style={{ gap: 28 }}>
              <Fact label="Last checked" value={tally ? fmt.time(tally.checkedAt) : 'Never'} />
              <Fact label="Last sync activity" value={state?.lastBackgroundSync ? fmt.dateTime(state.lastBackgroundSync) : 'Never'} />
              <Fact
                label="Tally status"
                value={<span style={{ color: checking ? undefined : view?.color }}>{checking ? 'Checking…' : tallyError ? 'Not checked' : view?.label}</span>}
              />
              <Fact label="Connected company" value={company} />
              <Fact label="Organization" value={session?.organizationName || 'Current Organization'} />
            </div>
            {!checking && (tallyError || tally?.message) && <span className="small" style={{ color: 'var(--danger)' }}>{tallyError ?? tally?.message}</span>}
          </div>
          <Button variant="primary" busy={checking} onClick={() => void checkTally(true)}><RefreshCw />Check now</Button>
        </div>
      </Card>

      {!stats && !statsError ? (
        <Loading label="Loading dashboard…" />
      ) : (
        <>
          <div className="grid" style={{ gridTemplateColumns: 'minmax(0, 2fr) minmax(0, 1fr)' }}>
            <ChartCard title="Sync volume" subtitle="Vouchers per day, by voucher date, over the last 7 days">
              {volumes.length === 0 ? (
                <Empty title="No vouchers in the last 7 days">Run a sync to see daily volumes here.</Empty>
              ) : (
                <ResponsiveContainer width="100%" height={300}>
                  <LineChart data={volumes} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
                    <CartesianGrid stroke={GRID} vertical={false} />
                    <XAxis dataKey="day" tick={AXIS} tickLine={false} axisLine={{ stroke: GRID }} />
                    <YAxis tick={AXIS} tickLine={false} axisLine={false} allowDecimals={false} domain={[0, 'auto']} width={48} />
                    <Tooltip />
                    <Line type="linear" dataKey="count" name="Vouchers" stroke={SERIES.primary} strokeWidth={2} dot={{ r: 4 }} activeDot={{ r: 6 }} isAnimationActive={false} />
                  </LineChart>
                </ResponsiveContainer>
              )}
            </ChartCard>

            <Card title="Realtime activity" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
              <LogView logs={logs} height={330} />
            </Card>
          </div>

          <div className="grid" style={{ gridTemplateColumns: 'minmax(0, 1.35fr) minmax(0, 1fr)' }}>
            <ChartCard
              title="Daily flow and rolling mean"
              subtitle="Vouchers per day with a 3-day rolling mean"
              legend={[{ name: 'Daily flow', color: SERIES.blue }, { name: 'Rolling mean', color: SERIES.orange }]}
            >
              {volumes.length === 0 ? (
                <Empty title="No vouchers in the last 7 days" />
              ) : (
                <ResponsiveContainer width="100%" height={260}>
                  <ComposedChart data={volumes} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
                    <CartesianGrid stroke={GRID} vertical={false} />
                    <XAxis dataKey="day" tick={AXIS} tickLine={false} axisLine={{ stroke: GRID }} />
                    <YAxis tick={AXIS} tickLine={false} axisLine={false} domain={[0, 'auto']} width={48} />
                    <Tooltip />
                    <Area type="monotone" dataKey="count" name="Daily flow" stroke={SERIES.blue} strokeWidth={2} fill={SERIES.blue} fillOpacity={0.18} dot={false} isAnimationActive={false} />
                    <Line type="monotone" dataKey="mean" name="Rolling mean" stroke={SERIES.orange} strokeWidth={2} dot={{ r: 4 }} isAnimationActive={false} />
                  </ComposedChart>
                </ResponsiveContainer>
              )}
            </ChartCard>

            <ChartCard title="Top inventory movers" subtitle="Quantity sold, compared with the leading item">
              {movers.length === 0 ? (
                <Empty title="No inventory movement yet" />
              ) : (
                <div className="stack">
                  {movers.map((item, i) => {
                    const ratio = leader > 0 ? item.quantitySold / leader : 0
                    return (
                      <div key={item.itemName}>
                        <div className="row between" style={{ marginBottom: 4 }}>
                          <span className="grow" style={{ fontWeight: 600, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }} title={item.itemName}>
                            {item.itemName}
                          </span>
                          <span className="num" style={{ fontWeight: 600 }}>{fmt.int(item.quantitySold)}</span>
                        </div>
                        <Progress value={ratio * 100} />
                        <span className="small muted">
                          {leader <= 0 ? 'Awaiting activity' : i === 0 ? 'Lead mover' : `${Math.round(ratio * 100)}% of leader`}
                        </span>
                      </div>
                    )
                  })}
                </div>
              )}
            </ChartCard>
          </div>

          <div className="grid" style={{ gridTemplateColumns: 'minmax(0, 1fr) minmax(0, 1.2fr)' }}>
            <ChartCard title="GST distribution" subtitle="Tax amount by tax type">
              {gst.length === 0 ? (
                <Empty title="No GST data" />
              ) : (
                <div className="row" style={{ alignItems: 'center' }}>
                  <div style={{ flex: '1 1 0', minWidth: 0 }}>
                    <ResponsiveContainer width="100%" height={260}>
                      <PieChart>
                        <Pie data={gst} dataKey="value" nameKey="name" innerRadius="55%" outerRadius="85%" paddingAngle={2} stroke="var(--surface)" strokeWidth={2} isAnimationActive={false} />
                        <Tooltip />
                      </PieChart>
                    </ResponsiveContainer>
                  </div>
                  <table className="table" style={{ width: 'auto', flex: 'none' }}>
                    <tbody>
                      {gst.map((g) => (
                        <tr key={g.name}>
                          <td><span className="row" style={{ gap: 8 }}><span className="dot" style={{ background: g.fill }} />{g.name}</span></td>
                          <td className="num">{fmt.money(g.value)}</td>
                          <td className="num muted">{fmt.percent(gstTotal > 0 ? (g.value / gstTotal) * 100 : 0)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </ChartCard>

            <ChartCard title="Top items by quantity sold" subtitle="The five stock items with the highest quantity sold">
              {movers.length === 0 ? (
                <Empty title="No inventory movement yet" />
              ) : (
                <ResponsiveContainer width="100%" height={260}>
                  <BarChart data={movers} margin={{ top: 8, right: 16, bottom: 0, left: 0 }}>
                    <CartesianGrid stroke={GRID} vertical={false} />
                    <XAxis
                      dataKey="itemName"
                      tick={AXIS}
                      tickLine={false}
                      axisLine={{ stroke: GRID }}
                      interval={0}
                      tickFormatter={(name: string) => (name.length > 12 ? `${name.slice(0, 11)}…` : name)}
                    />
                    <YAxis tick={AXIS} tickLine={false} axisLine={false} domain={[0, 'auto']} width={64} tickFormatter={(v: number) => fmt.compact(v)} />
                    <Tooltip cursor={{ fill: 'rgb(15 118 110 / 8%)' }} />
                    <Bar dataKey="quantitySold" name="Qty sold" fill={SERIES.primary} radius={[4, 4, 0, 0]} maxBarSize={42} isAnimationActive={false} />
                  </BarChart>
                </ResponsiveContainer>
              )}
            </ChartCard>
          </div>
        </>
      )}
    </div>
  )
}

function Fact({ label, value }: { label: string; value: ReactNode }) {
  return (
    <div>
      <div className="small muted">{label}</div>
      <div style={{ fontWeight: 600 }}>{value}</div>
    </div>
  )
}

function ChartCard({ title, subtitle, legend, children }: {
  title: string
  subtitle: string
  legend?: { name: string; color: string }[]
  children: ReactNode
}) {
  return (
    <Card>
      <div className="row wrap between" style={{ marginBottom: 12, alignItems: 'flex-start' }}>
        <div>
          <h2>{title}</h2>
          <span className="small muted">{subtitle}</span>
        </div>
        {legend && (
          <div className="row small">
            {legend.map((l) => (
              <span key={l.name} className="row" style={{ gap: 6 }}><span className="dot" style={{ background: l.color }} />{l.name}</span>
            ))}
          </div>
        )}
      </div>
      {children}
    </Card>
  )
}
