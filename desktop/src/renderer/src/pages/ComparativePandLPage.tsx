import { useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { ArrowLeft, LineChart } from 'lucide-react'
import { api, rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { fmt } from '../lib/format'
import { Button, Card, Empty, Field, Loading, LoadError, Notice } from '../components/ui'

// VarianceReportRow (Models/Analytics/ReportingModels.cs), from
// FinancialAnalysisService.GetComparativeProfitLossAsync. The service never fills groupName.
interface VarianceRow {
  ledgerId: string
  ledgerName: string | null
  groupName: string | null
  period1Amount: number
  period2Amount: number
  varianceAmount: number
  variancePercentage: number
}

// GET /reports/ledger-groups (engine/Endpoints/ReportEndpoints.cs)
interface LedgerGroup {
  ledgerId: string
  groupName: string | null
}

interface Years {
  year1: number
  year2: number
}

function parseYear(text: string): number | null {
  const value = Number(text.trim())
  return /^\d{4}$/.test(text.trim()) && value >= 1900 && value <= 2999 ? value : null
}

export default function ComparativePandLPage() {
  const navigate = useNavigate()
  const { session } = useSession()
  const thisYear = new Date().getFullYear()
  // The WPF boxes were pre-filled with fixed years; its code falls back to last year and this year.
  const [year1Text, setYear1Text] = useState(String(thisYear - 1))
  const [year2Text, setYear2Text] = useState(String(thisYear))
  const [years, setYears] = useState<Years>({ year1: thisYear - 1, year2: thisYear })

  const rows = useAsync(
    () => rpc<VarianceRow[]>('FinancialAnalysisService', 'GetComparativeProfitLossAsync', { year1: years.year1, year2: years.year2 }),
    [years.year1, years.year2]
  )

  // Optional: the Group column. The table still works if this lookup fails.
  const groups = useAsync(() => api.get<LedgerGroup[]>('/reports/ledger-groups').catch(() => [] as LedgerGroup[]), [])
  const groupOf = useMemo(() => {
    const map = new Map<string, string>()
    for (const g of groups.data ?? []) if (g.groupName) map.set(g.ledgerId, g.groupName)
    return map
  }, [groups.data])

  const y1 = parseYear(year1Text)
  const y2 = parseYear(year2Text)
  const invalid = y1 === null || y2 === null

  const analyze = (): void => {
    if (y1 === null || y2 === null) return
    setYears({ year1: y1, year2: y2 })
    rows.reload()
  }

  const data = rows.data ?? []
  const groupName = (row: VarianceRow): string => row.groupName ?? groupOf.get(row.ledgerId) ?? ''

  const openLedger = (row: VarianceRow): void => {
    if (!row.ledgerName || row.ledgerName === 'Unknown') return
    const first = Math.min(years.year1, years.year2)
    const last = Math.max(years.year1, years.year2)
    const query = new URLSearchParams({ ledgerName: row.ledgerName, from: `${first}-01-01`, to: `${last}-12-31` })
    navigate(`/ledger-drilldown?${query.toString()}`)
  }

  return (
    <div className="page fill">
      <div className="row wrap" style={{ alignItems: 'flex-end' }}>
        <Button variant="ghost" onClick={() => navigate(-1)}>
          <ArrowLeft />
          Back
        </Button>
        <div className="grow">
          <h2>Variance Analysis (P&amp;L)</h2>
          <p className="muted small">Comparative performance across two calendar years, from the monthly ledger snapshots</p>
        </div>
        <Field label="Period 1 (year)">
          <input className="input" style={{ width: 90 }} inputMode="numeric" maxLength={4} value={year1Text} onChange={(e) => setYear1Text(e.target.value)} onKeyDown={(e) => e.key === 'Enter' && analyze()} />
        </Field>
        <Field label="Period 2 (year)">
          <input className="input" style={{ width: 90 }} inputMode="numeric" maxLength={4} value={year2Text} onChange={(e) => setYear2Text(e.target.value)} onKeyDown={(e) => e.key === 'Enter' && analyze()} />
        </Field>
        <Button variant="primary" disabled={invalid} busy={rows.loading} onClick={analyze}>
          {!rows.loading && <LineChart />}
          Analyze Variance
        </Button>
      </div>

      {invalid && <Notice tone="warn">Enter both periods as four-digit years, for example {thisYear - 1} and {thisYear}.</Notice>}

      <Card flush className="grow" style={{ display: 'flex', minHeight: 0 }}>
        {rows.error ? (
          <div style={{ padding: 18, flex: 1 }}>
            <LoadError message={`Analysis failed: ${rows.error}`} onRetry={rows.reload} />
          </div>
        ) : !rows.data ? (
          <div style={{ flex: 1 }}><Loading label="Comparing periods…" /></div>
        ) : data.length === 0 ? (
          <div style={{ flex: 1 }}>
            <Empty title="Nothing to compare">
              {!session?.hasDatabaseConfig
                ? 'No database is configured yet. Set one up in Settings, then run a sync.'
                : `There are no ledger balance snapshots for ${years.year1} or ${years.year2}. Snapshots are built during a sync.`}
            </Empty>
          </div>
        ) : (
          <div className="table-wrap" style={{ flex: 1, opacity: rows.loading ? 0.6 : 1 }}>
            <table className="table">
              <thead>
                <tr>
                  <th>Ledger Name</th>
                  <th style={{ width: 200 }}>Group</th>
                  <th className="num" style={{ width: 160 }}>{years.year1}</th>
                  <th className="num" style={{ width: 160 }}>{years.year2}</th>
                  <th className="num" style={{ width: 160 }}>Variance</th>
                  <th className="num" style={{ width: 110 }}>Change %</th>
                </tr>
              </thead>
              <tbody>
                {data.map((row) => {
                  const color = row.varianceAmount < 0 ? 'var(--danger)' : row.varianceAmount > 0 ? 'var(--ok)' : undefined
                  return (
                    <tr key={row.ledgerId} className="clickable" title="Double-click to open the ledger" onDoubleClick={() => openLedger(row)}>
                      <td>{row.ledgerName ?? 'Unknown'}</td>
                      <td className="muted">{groupName(row) || '—'}</td>
                      <td className="num">{fmt.money(row.period1Amount)}</td>
                      <td className="num">{fmt.money(row.period2Amount)}</td>
                      <td className="num" style={{ color, fontWeight: 600 }}>{fmt.money(row.varianceAmount)}</td>
                      <td className="num" style={{ color, fontWeight: 600 }}>{fmt.percent(row.variancePercentage)}</td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        )}
      </Card>
      {data.length > 0 && (
        <span className="muted small">
          {fmt.int(data.length)} ledgers. Amounts are credit minus debit for the year, so income is positive and expense is negative. Double-click a row to open the ledger.
        </span>
      )}
    </div>
  )
}
