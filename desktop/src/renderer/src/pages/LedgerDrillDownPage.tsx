import { useState } from 'react'
import { useLocation, useNavigate, useSearchParams } from 'react-router-dom'
import { ArrowLeft, ChevronLeft, ChevronRight } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { fmt } from '../lib/format'
import { Button, Card, Empty, LoadError, Loading, Notice } from '../components/ui'

// Services/Reports/LedgerDrillDownService.cs
interface LedgerEntryRow {
  date: string
  voucherNumber: string
  voucherType: string
  narration: string
  debit: number
  credit: number
  runningBalance: number
  voucherId: string
}

interface LedgerDrillDownResult {
  ledgerName: string
  periodFrom: string
  periodTo: string
  openingBalance: number
  runningOpeningBalance: number
  rows: LedgerEntryRow[]
  totalCount: number
  page: number
  pageSize: number
  totalPages: number
  hasPrevious: boolean
  hasNext: boolean
  firstRowNumber: number
  lastRowNumber: number
}

/**
 * Opened as /ledger-drilldown?ledgerName=<name>&from=<ISO date-time>&to=<ISO date-time>
 * (the same three values may instead be given in router location state).
 */
interface DrillDownParams {
  ledgerName: string
  from: string
  to: string
}

function isDate(value: string): boolean {
  return value !== '' && !Number.isNaN(new Date(value).getTime())
}

function text(value: unknown): string {
  return typeof value === 'string' ? value.trim() : ''
}

/** The period bounds are sent as UTC wall-clock times, so show their UTC calendar date. */
function periodDate(value: string): string {
  const d = new Date(value)
  return Number.isNaN(d.getTime())
    ? '—'
    : d.toLocaleDateString('en-IN', { day: '2-digit', month: 'short', year: 'numeric', timeZone: 'UTC' })
}

function Entries({ params }: { params: DrillDownParams }) {
  const navigate = useNavigate()
  const [page, setPage] = useState(1)

  const ledger = useAsync(
    () => rpc<LedgerDrillDownResult>('LedgerDrillDownService', 'GetAsync', { ledgerName: params.ledgerName, from: params.from, to: params.to, page }),
    [params.ledgerName, params.from, params.to, page]
  )

  const result = ledger.data
  const rows = result?.rows ?? []

  return (
    <div className="page fill">
      <Card>
        <div className="row wrap">
          <Button onClick={() => navigate(-1)}><ArrowLeft /> Back</Button>
          <div className="grow" style={{ minWidth: 200 }}>
            <h2 style={{ color: 'var(--teal)', wordBreak: 'break-word' }}>{result?.ledgerName ?? params.ledgerName}</h2>
            <span className="muted small">{periodDate(params.from)} to {periodDate(params.to)}</span>
          </div>
          {result && (
            <>
              <div style={{ background: 'var(--info-soft)', borderRadius: 'var(--radius-sm)', padding: '8px 14px', textAlign: 'right' }}>
                <div className="small" style={{ fontWeight: 700, color: 'var(--info)' }}>Opening Balance</div>
                <div className="num" style={{ fontSize: 16, fontWeight: 600, color: 'var(--info)' }}>{fmt.drCr(result.openingBalance)}</div>
              </div>
              <div style={{ background: 'var(--surface-2)', borderRadius: 'var(--radius-sm)', padding: '8px 14px', textAlign: 'right' }}>
                <div className="small muted" style={{ fontWeight: 700 }}>Total Entries</div>
                <div className="num" style={{ fontSize: 16, fontWeight: 600 }}>{fmt.int(result.totalCount)}</div>
              </div>
            </>
          )}
        </div>
      </Card>

      {result && !ledger.error && result.page > 1 && (
        <Notice tone="warn">Opening balance carried forward into this page: {fmt.drCr(result.runningOpeningBalance)}</Notice>
      )}

      <Card flush className="grow" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
        {ledger.error ? (
          <div style={{ padding: 18 }}>
            <LoadError message={`Failed to load ledger entries: ${ledger.error}`} onRetry={ledger.reload} />
          </div>
        ) : !result ? (
          <Loading label="Loading ledger entries…" />
        ) : (
          <>
            {rows.length === 0 ? (
              <div style={{ flex: 1 }}>
                <Empty title="No entries">This ledger has no entries in the selected period.</Empty>
              </div>
            ) : (
              <div className="table-wrap" style={{ flex: 1, opacity: ledger.loading ? 0.6 : 1 }}>
                <table className="table">
                  <thead>
                    <tr>
                      <th style={{ width: 110 }}>Date</th>
                      <th style={{ width: 120 }}>Voucher No</th>
                      <th style={{ width: 120 }}>Type</th>
                      <th>Narration</th>
                      <th className="num" style={{ width: 140 }}>Debit</th>
                      <th className="num" style={{ width: 140 }}>Credit</th>
                      <th className="num" style={{ width: 160 }}>Balance</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rows.map((r, i) => (
                      <tr key={`${r.voucherId}-${i}`}>
                        <td style={{ whiteSpace: 'nowrap' }}>{fmt.date(r.date)}</td>
                        <td>{r.voucherNumber}</td>
                        <td>{r.voucherType}</td>
                        <td style={{ wordBreak: 'break-word' }}>{r.narration}</td>
                        <td className="num">{r.debit !== 0 ? fmt.money(r.debit) : ''}</td>
                        <td className="num">{r.credit !== 0 ? fmt.money(r.credit) : ''}</td>
                        <td className="num" style={{ fontWeight: 600, color: r.runningBalance < 0 ? 'var(--danger)' : undefined }}>
                          {r.runningBalance === 0 ? `${fmt.money(0)} Dr` : fmt.drCr(r.runningBalance)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            <div className="row between" style={{ padding: '10px 12px', borderTop: '1px solid var(--border)' }}>
              <span className="muted">
                {result.totalCount === 0
                  ? 'No entries'
                  : `Showing ${fmt.int(result.firstRowNumber)}–${fmt.int(result.lastRowNumber)} of ${fmt.int(result.totalCount)} entries`}
              </span>
              <div className="row" style={{ gap: 8 }}>
                <Button size="small" disabled={!result.hasPrevious || ledger.loading} onClick={() => setPage(result.page - 1)}>
                  <ChevronLeft /> Previous
                </Button>
                <span className="small">Page {fmt.int(result.page)} of {fmt.int(result.totalPages)}</span>
                <Button size="small" disabled={!result.hasNext || ledger.loading} onClick={() => setPage(result.page + 1)}>
                  Next <ChevronRight />
                </Button>
              </div>
            </div>
          </>
        )}
      </Card>
    </div>
  )
}

export default function LedgerDrillDownPage() {
  const navigate = useNavigate()
  const location = useLocation()
  const [query] = useSearchParams()
  const state = (location.state ?? {}) as Record<string, unknown>

  const ledgerName = text(query.get('ledgerName')) || text(state.ledgerName)
  const from = text(query.get('from')) || text(state.from)
  const to = text(query.get('to')) || text(state.to)

  if (!ledgerName || !isDate(from) || !isDate(to)) {
    return (
      <div className="page">
        <Card>
          <Empty title="No ledger selected">
            This screen shows the entries of one ledger for a period. Open it by double-clicking a ledger in the Trial Balance.
          </Empty>
          <div className="row" style={{ justifyContent: 'center' }}>
            <Button variant="primary" onClick={() => navigate('/trial-balance')}>Go to Trial Balance</Button>
          </div>
        </Card>
      </div>
    )
  }

  return <Entries key={`${ledgerName}|${from}|${to}`} params={{ ledgerName, from, to }} />
}
