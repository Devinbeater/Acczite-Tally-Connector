import { useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { ArrowDown, ArrowLeft, ArrowUp, Download, LineChart, SearchCheck } from 'lucide-react'
import { api, errorMessage } from '../lib/api'
import { fmt, toCsv, toInputDate } from '../lib/format'
import { Badge, Button, Card, Empty, Field, Loading, LoadError, Notice, useDialogs } from '../components/ui'

const REPORT_TYPES = [
  { id: 'sync-history', label: 'Sync History', hint: 'Every sync log line in the period, newest first.' },
  { id: 'ledger-summary', label: 'Ledger Summary', hint: 'Entries and debit / credit movement per ledger in the period.' },
  { id: 'voucher-register', label: 'Voucher Register', hint: 'Voucher count and total value per voucher type in the period.' },
  { id: 'error-log', label: 'Error Log', hint: 'Sync log lines recorded as errors in the period.' },
  { id: 'collection-overview', label: 'Collection Overview', hint: 'Row counts of the synced tables. Not filtered by date.' }
] as const

type ReportType = (typeof REPORT_TYPES)[number]['id']

// GET /reports/generate (engine/Endpoints/ReportEndpoints.cs)
interface ReportRow {
  timestamp: string | null
  collection: string
  recordCount: number
  status: string
  direction: string
  details: string
}

interface ReportResponse {
  rows: ReportRow[]
  truncated: boolean
  note: string | null
}

interface Generated {
  type: ReportType
  from: string
  to: string
  at: Date
  rows: ReportRow[]
  truncated: boolean
  note: string | null
}

type SortKey = 'timestamp' | 'collection' | 'recordCount' | 'status' | 'direction' | 'details'

const COLUMNS: { key: SortKey; label: string; width?: number; numeric?: boolean }[] = [
  { key: 'timestamp', label: 'Timestamp', width: 170 },
  { key: 'collection', label: 'Collection', width: 200 },
  { key: 'recordCount', label: 'Records', width: 90, numeric: true },
  { key: 'status', label: 'Status', width: 110 },
  { key: 'direction', label: 'Direction', width: 150 },
  { key: 'details', label: 'Details' }
]

function statusTone(status: string): 'ok' | 'danger' | 'teal' | undefined {
  if (status === 'Success') return 'ok'
  if (status === 'Failed') return 'danger'
  if (status === 'Active') return 'teal'
  return undefined
}

function pad(n: number): string {
  return String(n).padStart(2, '0')
}

/** yyyy-MM-dd HH:mm:ss in local time, as the WPF report printed it. */
function stamp(value: string | null): string {
  if (!value) return ''
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) return ''
  return `${toInputDate(d)} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

function labelOf(type: ReportType): string {
  return REPORT_TYPES.find((t) => t.id === type)?.label ?? type
}

export default function ReportsPage() {
  const navigate = useNavigate()
  const dialogs = useDialogs()

  const [type, setType] = useState<ReportType>('sync-history')
  // Same default as the WPF screen: the last seven days.
  const [from, setFrom] = useState(() => {
    const d = new Date()
    d.setDate(d.getDate() - 7)
    return toInputDate(d)
  })
  const [to, setTo] = useState(() => toInputDate(new Date()))

  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [report, setReport] = useState<Generated | null>(null)
  const [sort, setSort] = useState<{ key: SortKey; descending: boolean } | null>(null)

  const invalid = !from || !to || from > to
  const selected = REPORT_TYPES.find((t) => t.id === type)

  const generate = async (): Promise<void> => {
    if (invalid || loading) return
    setLoading(true)
    setError(null)
    try {
      const response = await api.get<ReportResponse>('/reports/generate', { type, from, to })
      setReport({ type, from, to, at: new Date(), rows: response.rows ?? [], truncated: response.truncated, note: response.note })
      setSort(null)
    } catch (e) {
      setError(errorMessage(e))
    } finally {
      setLoading(false)
    }
  }

  const rows = useMemo(() => {
    const list = report?.rows ?? []
    if (!sort) return list
    const sign = sort.descending ? -1 : 1
    return list.slice().sort((a, b) => {
      const x = a[sort.key]
      const y = b[sort.key]
      if (typeof x === 'number' && typeof y === 'number') return (x - y) * sign
      return String(x ?? '').localeCompare(String(y ?? '')) * sign
    })
  }, [report, sort])

  const toggleSort = (key: SortKey): void =>
    setSort((current) => (current?.key === key ? { key, descending: !current.descending } : { key, descending: false }))

  const exportCsv = async (): Promise<void> => {
    if (!report || report.rows.length === 0) {
      await dialogs.alert('No Data', 'Generate a report first before exporting.')
      return
    }
    const csv = toCsv(
      ['Timestamp', 'Collection', 'Records', 'Status', 'Direction', 'Details'],
      rows.map((r) => [stamp(r.timestamp), r.collection, r.recordCount, r.status, r.direction, r.details])
    )
    const now = new Date()
    const name = `Acczite_Report_${toInputDate(now).replace(/-/g, '')}_${pad(now.getHours())}${pad(now.getMinutes())}${pad(now.getSeconds())}.csv`
    try {
      // A leading byte-order mark makes Excel read the rupee sign correctly.
      const path = await window.acczite.saveTextFile(name, `﻿${csv}`)
      if (path) await dialogs.alert('Export Complete', `Report exported successfully.\n\n${path}`, 'ok')
    } catch (e) {
      await dialogs.alert('Export Failed', errorMessage(e), 'danger')
    }
  }

  const total = report?.rows.length ?? 0
  const okCount = report?.rows.filter((r) => r.status === 'Success').length ?? 0
  const failedCount = report?.rows.filter((r) => r.status === 'Failed').length ?? 0
  const dateless = report?.type === 'collection-overview'

  return (
    <div className="page fill">
      <div className="row wrap">
        <Button variant="ghost" onClick={() => navigate(-1)}>
          <ArrowLeft />
          Back
        </Button>
        <div className="grow">
          <h2>Reports &amp; Analytics</h2>
          <p className="muted small">Generate, view, and export detailed sync reports from your Tally data.</p>
        </div>
        <Button variant="primary" onClick={() => navigate('/comparative-profit-loss')}>
          <LineChart />
          Variance Analysis (P&amp;L)
        </Button>
        <Button variant="primary" onClick={() => navigate('/anomalies')}>
          <SearchCheck />
          Smart Audit (Anomalies)
        </Button>
      </div>

      <Card>
        <div className="row wrap" style={{ alignItems: 'flex-end' }}>
          <Field label="Report">
            <select className="select" style={{ width: 210 }} value={type} onChange={(e) => setType(e.target.value as ReportType)}>
              {REPORT_TYPES.map((t) => <option key={t.id} value={t.id}>{t.label}</option>)}
            </select>
          </Field>
          <Field label="From">
            <input className="input" type="date" style={{ width: 160 }} value={from} max={to || undefined} disabled={type === 'collection-overview'} onChange={(e) => setFrom(e.target.value)} />
          </Field>
          <Field label="To">
            <input className="input" type="date" style={{ width: 160 }} value={to} min={from || undefined} disabled={type === 'collection-overview'} onChange={(e) => setTo(e.target.value)} />
          </Field>
          <span className="muted small grow" style={{ paddingBottom: 9 }}>{selected?.hint}</span>
          <Button variant="primary" disabled={invalid} busy={loading} onClick={() => void generate()}>Generate</Button>
          <Button disabled={total === 0} onClick={() => void exportCsv()}>
            <Download />
            Export CSV
          </Button>
        </div>
      </Card>

      {from && to && from > to && <Notice tone="warn">The From date must not be after the To date.</Notice>}
      {error && <LoadError message={`The report could not be generated: ${error}`} onRetry={() => void generate()} />}

      <Card flush className="grow" style={{ display: 'flex', flexDirection: 'column', minHeight: 320 }}>
        <div className="grid cols-4" style={{ background: 'var(--teal-soft)', padding: '10px 16px' }}>
          <div>
            <div className="small muted">Total Records</div>
            <div className="num" style={{ textAlign: 'left', fontSize: 18, fontWeight: 700, color: 'var(--teal)' }}>{report ? fmt.int(total) : '—'}</div>
          </div>
          <div>
            <div className="small muted">Synced OK</div>
            <div className="num" style={{ textAlign: 'left', fontSize: 18, fontWeight: 700, color: 'var(--ok)' }}>{report ? fmt.int(okCount) : '—'}</div>
          </div>
          <div>
            <div className="small muted">Errors</div>
            <div className="num" style={{ textAlign: 'left', fontSize: 18, fontWeight: 700, color: 'var(--danger)' }}>{report ? fmt.int(failedCount) : '—'}</div>
          </div>
          <div>
            <div className="small muted">Last Generated</div>
            <div style={{ fontSize: 18, fontWeight: 700 }}>
              {report ? report.at.toLocaleTimeString('en-IN', { hour: '2-digit', minute: '2-digit', hour12: true }) : '—'}
            </div>
          </div>
        </div>

        <div style={{ flex: 1, minHeight: 0, display: 'flex' }}>
          {loading && !report ? (
            <div style={{ flex: 1 }}><Loading label="Generating report…" /></div>
          ) : !report ? (
            <div style={{ flex: 1 }}><Empty title="No report yet">Choose a report and a period, then select Generate.</Empty></div>
          ) : total === 0 ? (
            <div style={{ flex: 1 }}>
              <Empty title="No records">{report.note ?? `"${labelOf(report.type)}" has nothing for this period.`}</Empty>
            </div>
          ) : (
            <div className="table-wrap" style={{ flex: 1, opacity: loading ? 0.6 : 1 }}>
              <table className="table">
                <thead>
                  <tr>
                    {COLUMNS.map((column) => (
                      <th
                        key={column.key}
                        className={column.numeric ? 'num' : undefined}
                        style={{ width: column.width, cursor: 'pointer', userSelect: 'none' }}
                        aria-sort={sort?.key === column.key ? (sort.descending ? 'descending' : 'ascending') : undefined}
                        onClick={() => toggleSort(column.key)}
                      >
                        {column.label}
                        {sort?.key === column.key &&
                          (sort.descending
                            ? <ArrowDown style={{ width: 12, height: 12, marginLeft: 4, verticalAlign: -1 }} />
                            : <ArrowUp style={{ width: 12, height: 12, marginLeft: 4, verticalAlign: -1 }} />)}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {rows.map((row, index) => (
                    <tr key={`${row.timestamp ?? ''}-${row.collection}-${index}`}>
                      <td className="mono">{stamp(row.timestamp) || '—'}</td>
                      <td>{row.collection}</td>
                      <td className="num">{fmt.int(row.recordCount)}</td>
                      <td><Badge tone={statusTone(row.status)}>{row.status}</Badge></td>
                      <td>{row.direction}</td>
                      <td style={{ whiteSpace: 'pre-wrap', wordBreak: 'break-word' }}>{row.details}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>

        <div className="small muted" style={{ background: 'var(--surface-2)', borderTop: '1px solid var(--border)', padding: '8px 16px' }}>
          {!report
            ? 'Generate a report to view data.'
            : `Showing ${fmt.int(total)} records for "${labelOf(report.type)}"` +
              (dateless ? '' : ` (${fmt.date(`${report.from}T00:00:00`)} — ${fmt.date(`${report.to}T00:00:00`)})`) +
              (report.truncated ? '. Only the first 1,000 rows are shown; narrow the period to see the rest.' : '')}
        </div>
      </Card>
    </div>
  )
}
