import { useState } from 'react'
import { Download, FileBarChart } from 'lucide-react'
import { Cell, Pie, PieChart, ResponsiveContainer, Tooltip } from 'recharts'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { fmt, toCsv, toInputDate } from '../lib/format'
import { Button, Card, Empty, Field, Loading, LoadError, Notice, Stat } from '../components/ui'

// Acczite20.Services.Reports.GstReportService (Services/Reports/GstReportService.cs)
interface GstSummary {
  totalTaxableValue: number
  totalCgst: number
  totalSgst: number
  totalIgst: number
  totalTaxAmount: number
}

interface GstRateRow {
  taxRate: number
  taxableValue: number
  cgstAmount: number
  sgstAmount: number
  igstAmount: number
  totalTax: number
}

interface GstReport {
  summary: GstSummary
  rateWise: GstRateRow[]
}

interface Range {
  from: string
  to: string
}

const startOfDay = (day: string): string => `${day}T00:00:00`
const endOfDay = (day: string): string => `${day}T23:59:59.999`

function defaultRange(): Range {
  // Same default as the WPF screen: the last month up to today.
  const today = new Date()
  const from = new Date(today.getFullYear(), today.getMonth() - 1, today.getDate())
  // "31 March minus one month" must not roll forward into March.
  if (from.getDate() !== today.getDate()) from.setDate(0)
  return { from: toInputDate(from), to: toInputDate(today) }
}

// Categorical series colours, checked for colour-blind separation and contrast on the card surface.
const SERIES = [
  { key: 'CGST', color: '#2563eb' },
  { key: 'SGST', color: '#0d9488' },
  { key: 'IGST', color: '#d97706' }
] as const

function TaxDistribution({ summary }: { summary: GstSummary }) {
  const values = [summary.totalCgst, summary.totalSgst, summary.totalIgst]
  const slices = SERIES.map((s, i) => ({ name: s.key, value: Math.max(0, values[i]), color: s.color }))
  const total = slices.reduce((sum, s) => sum + s.value, 0)

  if (total <= 0) return <Empty title="No tax in this period" />

  return (
    <div className="stack">
      <div style={{ height: 200 }}>
        <ResponsiveContainer width="100%" height="100%">
          <PieChart>
            <Pie data={slices.filter((s) => s.value > 0)} dataKey="value" nameKey="name" innerRadius={52} outerRadius={84} paddingAngle={2} stroke="var(--surface)" strokeWidth={2} isAnimationActive={false}>
              {slices.filter((s) => s.value > 0).map((s) => <Cell key={s.name} fill={s.color} />)}
            </Pie>
            <Tooltip formatter={(value) => fmt.money(Number(value))} />
          </PieChart>
        </ResponsiveContainer>
      </div>
      <div className="stack" style={{ gap: 6 }}>
        {slices.map((s) => (
          <div key={s.name} className="row between">
            <span className="row" style={{ gap: 8 }}>
              <span style={{ width: 10, height: 10, borderRadius: 2, background: s.color, flex: 'none' }} />
              {s.name}
            </span>
            <span className="num">
              {fmt.money(s.value)} <span className="muted small">({fmt.percent((s.value / total) * 100)})</span>
            </span>
          </div>
        ))}
      </div>
    </div>
  )
}

export default function GstReportingPage() {
  const { session } = useSession()
  const [draft, setDraft] = useState<Range>(defaultRange)
  const [range, setRange] = useState<Range>(draft)

  const report = useAsync(async (): Promise<GstReport> => {
    const args = { fromDate: startOfDay(range.from), toDate: endOfDay(range.to) }
    // One after the other, as in the WPF screen: both calls share one database context.
    const summary = await rpc<GstSummary>('GstReportService', 'GetGstSummaryAsync', args)
    const rateWise = await rpc<GstRateRow[]>('GstReportService', 'GetRateWiseSummaryAsync', args)
    return { summary, rateWise }
  }, [range.from, range.to])

  const invalid = !draft.from || !draft.to || draft.from > draft.to
  const generate = (): void => {
    setRange(draft)
    report.reload()
  }

  const data = report.data
  const rows = data?.rateWise ?? []
  const mongo = (session?.databaseType ?? '').toLowerCase().includes('mongo')

  const exportCsv = async (): Promise<void> => {
    if (!data) return
    const csv = toCsv(
      ['Tax Rate (%)', 'Taxable Value', 'CGST', 'SGST', 'IGST', 'Total Tax'],
      [
        ...rows.map((r) => [r.taxRate, r.taxableValue, r.cgstAmount, r.sgstAmount, r.igstAmount, r.totalTax]),
        ['Total (summary)', data.summary.totalTaxableValue, data.summary.totalCgst, data.summary.totalSgst, data.summary.totalIgst, data.summary.totalTaxAmount]
      ]
    )
    await window.acczite.saveTextFile(`gst-report-${range.from}-to-${range.to}.csv`, csv)
  }

  return (
    <div className="page">
      <div className="row wrap" style={{ alignItems: 'flex-end' }}>
        <h2 className="grow">GST Health Report</h2>
        <Field label="From">
          <input className="input" type="date" style={{ width: 150 }} value={draft.from} max={draft.to || undefined} onChange={(e) => setDraft({ ...draft, from: e.target.value })} />
        </Field>
        <Field label="To">
          <input className="input" type="date" style={{ width: 150 }} value={draft.to} min={draft.from || undefined} onChange={(e) => setDraft({ ...draft, to: e.target.value })} />
        </Field>
        <Button variant="primary" disabled={invalid} busy={report.loading} onClick={generate}>
          {!report.loading && <FileBarChart />}
          Generate Report
        </Button>
      </div>

      {draft.from && draft.to && draft.from > draft.to && <Notice tone="warn">The From date must not be after the To date.</Notice>}
      {!session?.hasDatabaseConfig && <Notice tone="warn">No database is configured yet. Set one up in Settings, then run a sync.</Notice>}
      {session?.hasDatabaseConfig && mongo && <Notice tone="info">The GST report reads the SQL tables and stays empty for a MongoDB connection.</Notice>}

      {report.error ? (
        <LoadError message={`Failed to load GST report: ${report.error}`} onRetry={report.reload} />
      ) : !data ? (
        <Loading label="Preparing GST report…" />
      ) : (
        <div className="stack" style={{ gap: 16, opacity: report.loading ? 0.6 : 1 }}>
          <div className="grid cols-4">
            <Stat label="Total Taxable Value" value={fmt.money(data.summary.totalTaxableValue)} />
            <Stat label="CGST" value={fmt.money(data.summary.totalCgst)} />
            <Stat label="SGST" value={fmt.money(data.summary.totalSgst)} />
            <Stat label="IGST" value={fmt.money(data.summary.totalIgst)} />
          </div>

          <div style={{ display: 'grid', gridTemplateColumns: 'minmax(0, 1fr) 350px', gap: 16, alignItems: 'start' }}>
            <Card title="GST Rate-wise Summary" flush>
              {rows.length === 0 ? (
                <Empty title="No GST entries in this period">
                  Nothing was recorded between {fmt.date(startOfDay(range.from))} and {fmt.date(startOfDay(range.to))}. Check the period, or run a sync.
                </Empty>
              ) : (
                <div className="table-wrap" style={{ marginTop: 12 }}>
                  <table className="table">
                    <thead>
                      <tr>
                        <th>Tax Rate (%)</th>
                        <th className="num">Taxable Value</th>
                        <th className="num">CGST</th>
                        <th className="num">SGST</th>
                        <th className="num">IGST</th>
                        <th className="num">Total Tax</th>
                      </tr>
                    </thead>
                    <tbody>
                      {rows.map((r) => (
                        <tr key={r.taxRate}>
                          <td>{r.taxRate}%</td>
                          <td className="num">{fmt.money(r.taxableValue)}</td>
                          <td className="num">{fmt.money(r.cgstAmount)}</td>
                          <td className="num">{fmt.money(r.sgstAmount)}</td>
                          <td className="num">{fmt.money(r.igstAmount)}</td>
                          <td className="num" style={{ fontWeight: 600 }}>{fmt.money(r.totalTax)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </Card>

            <div className="stack" style={{ gap: 16 }}>
              <Card title="Tax Distribution">
                <TaxDistribution summary={data.summary} />
              </Card>
              <Card title="Quick Actions">
                <Button block disabled={rows.length === 0} onClick={() => void exportCsv()}>
                  <Download />
                  Export CSV (opens in Excel)
                </Button>
              </Card>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
