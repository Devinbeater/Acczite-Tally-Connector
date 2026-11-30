import { useRef, useState, type FormEvent } from 'react'
import { ChevronLeft, ChevronRight, RefreshCw } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { fmt, toInputDate } from '../lib/format'
import { Button, Card, Empty, Field, LoadError, Loading } from '../components/ui'

// Services/Reports/DaybookService.cs
interface DaybookRow {
  voucherId: string
  voucherDate: string
  voucherNumber: string
  voucherType: string
  partyLedgerName: string
  narration: string
  debitAmount: number
  creditAmount: number
}

interface PagedDaybookResult {
  rows: DaybookRow[]
  totalCount: number
  page: number
  pageSize: number
  totalPages: number
  hasPrevious: boolean
  hasNext: boolean
  periodTotalDebit: number
  periodTotalCredit: number
}

interface PeriodTotals {
  range: string
  debit: number
  credit: number
}

const PAGE_SIZE = 100

function monthStart(): string {
  const now = new Date()
  return toInputDate(new Date(now.getFullYear(), now.getMonth(), 1))
}

export default function DaybookPage() {
  // Pickers are applied when Refresh is pressed, as in the Windows app.
  const [from, setFrom] = useState(monthStart)
  const [to, setTo] = useState(() => toInputDate(new Date()))
  const [query, setQuery] = useState(() => ({ from: monthStart(), to: toInputDate(new Date()), page: 1 }))

  // Period totals cover every page, so they are computed once per date range and reused while paging.
  const totalsCache = useRef<PeriodTotals | null>(null)

  const book = useAsync(async () => {
    const range = `${query.from}|${query.to}`
    const haveTotals = totalsCache.current?.range === range
    const result = await rpc<PagedDaybookResult>('DaybookService', 'GetPagedAsync', {
      from: `${query.from}T00:00:00`,
      to: `${query.to}T00:00:00`,
      page: query.page,
      pageSize: PAGE_SIZE,
      skipPeriodTotals: haveTotals
    })
    // The service returns early, without totals, when the page has no rows.
    if (!haveTotals && result.rows.length > 0) {
      totalsCache.current = { range, debit: result.periodTotalDebit, credit: result.periodTotalCredit }
    }
    const totals = totalsCache.current?.range === range ? totalsCache.current : null
    return { result, totals }
  }, [query.from, query.to, query.page])

  const refresh = (e?: FormEvent): void => {
    e?.preventDefault()
    totalsCache.current = null
    // An emptied picker falls back to the defaults the Windows app used.
    const nextFrom = from || monthStart()
    const nextTo = to || toInputDate(new Date())
    if (!from) setFrom(nextFrom)
    if (!to) setTo(nextTo)
    setQuery({ from: nextFrom, to: nextTo, page: 1 })
    book.reload()
  }

  const result = book.data?.result
  const totals = book.data?.totals
  const rows = result?.rows ?? []

  return (
    <div className="page fill">
      <Card>
        <form className="row wrap between" style={{ alignItems: 'flex-end' }} onSubmit={refresh}>
          <span className="muted">Chronological view of all synchronized Tally transactions.</span>
          <div className="row" style={{ alignItems: 'flex-end' }}>
            <div style={{ width: 160 }}>
              <Field label="From">
                <input className="input" type="date" value={from} max={to || undefined} onChange={(e) => setFrom(e.target.value)} />
              </Field>
            </div>
            <div style={{ width: 160 }}>
              <Field label="To">
                <input className="input" type="date" value={to} min={from || undefined} onChange={(e) => setTo(e.target.value)} />
              </Field>
            </div>
            <Button variant="primary" type="submit" busy={book.loading && !!book.data}>
              <RefreshCw /> Refresh
            </Button>
          </div>
        </form>
      </Card>

      <Card flush className="grow" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
        {book.error ? (
          <div style={{ padding: 18 }}>
            <LoadError message={`Failed to load daybook: ${book.error}`} onRetry={book.reload} />
          </div>
        ) : !result ? (
          <Loading label="Loading daybook…" />
        ) : rows.length === 0 ? (
          <Empty title="No transactions found for this period.">Try adjusting the filters or run a synchronization.</Empty>
        ) : (
          <>
            <div className="table-wrap" style={{ flex: 1, opacity: book.loading ? 0.6 : 1 }}>
              <table className="table">
                <thead>
                  <tr>
                    <th style={{ width: 110 }}>Date</th>
                    <th style={{ width: 110 }}>Vch No</th>
                    <th style={{ width: 130 }}>Type</th>
                    <th>Particulars</th>
                    <th className="num" style={{ width: 150 }}>Debit</th>
                    <th className="num" style={{ width: 150 }}>Credit</th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((r) => (
                    <tr key={r.voucherId}>
                      <td style={{ whiteSpace: 'nowrap' }}>{fmt.date(r.voucherDate)}</td>
                      <td>{r.voucherNumber}</td>
                      <td>{r.voucherType}</td>
                      <td>
                        <div style={{ fontWeight: 600 }}>{r.partyLedgerName}</div>
                        {r.narration && <div className="muted small" style={{ wordBreak: 'break-word' }}>{r.narration}</div>}
                      </td>
                      <td className="num">{r.debitAmount > 0 ? fmt.money(r.debitAmount) : ''}</td>
                      <td className="num">{r.creditAmount > 0 ? fmt.money(r.creditAmount) : ''}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

            {totals && (
              <div className="row" style={{ padding: '10px 12px', background: 'var(--surface-2)', borderTop: '1px solid var(--border)', fontWeight: 600 }}>
                <span className="grow">Period Totals</span>
                <span className="num" style={{ width: 150 }}>{fmt.money(totals.debit)}</span>
                <span className="num" style={{ width: 150 }}>{fmt.money(totals.credit)}</span>
              </div>
            )}

            <div className="row between" style={{ padding: '10px 12px', borderTop: '1px solid var(--border)' }}>
              <span className="muted">
                Page {fmt.int(result.page)} of {fmt.int(result.totalPages)} ({fmt.int(result.totalCount)} entries)
              </span>
              <div className="row" style={{ gap: 8 }}>
                <Button size="small" disabled={!result.hasPrevious || book.loading} onClick={() => setQuery({ ...query, page: result.page - 1 })}>
                  <ChevronLeft /> Prev
                </Button>
                <Button size="small" disabled={!result.hasNext || book.loading} onClick={() => setQuery({ ...query, page: result.page + 1 })}>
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
