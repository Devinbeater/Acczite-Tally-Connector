import { useState, type FormEvent, type ReactNode } from 'react'
import { useSearchParams } from 'react-router-dom'
import { ChevronLeft, ChevronRight, Search } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { fmt, toInputDate } from '../lib/format'
import { Button, Card, Empty, Field, LoadError, Loading, Notice } from '../components/ui'

// Services/Explorer/VoucherExplorerService.cs
interface VoucherListItem {
  id: string
  rawId: string
  voucherNumber: string
  date: string
  narration: string
  amount: number
  voucherTypeName: string
  partyLedgerName: string
}

/** A raw MongoDB sub-document, sent by the engine as relaxed extended JSON. */
type BsonDoc = Record<string, unknown>

interface VoucherDetail {
  voucherNumber: string
  narration: string
  date: string
  totalAmount: number
  ledgerEntries: BsonDoc[]
  inventory: BsonDoc[]
  gst: BsonDoc[]
}

interface Paged<T> {
  item1: T[]
  item2: number
}

interface Filters {
  search: string
  from: string
  to: string
}

const PAGE_SIZE = 50

function daysAgo(days: number): Date {
  const d = new Date()
  d.setDate(d.getDate() - days)
  return d
}

/** The service treats the search text as a regular expression; send it as literal text. */
function escapeRegex(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

function pick(doc: BsonDoc, ...names: string[]): unknown {
  for (const name of names) {
    const value = doc[name]
    if (value !== undefined && value !== null) return value
  }
  return undefined
}

function bsonNumber(value: unknown): number {
  if (typeof value === 'number') return Number.isFinite(value) ? value : 0
  if (typeof value === 'string') return Number(value) || 0
  if (value && typeof value === 'object') {
    const wrapped = value as Record<string, unknown>
    for (const key of ['$numberDecimal', '$numberDouble', '$numberLong', '$numberInt']) {
      if (typeof wrapped[key] === 'string') return Number(wrapped[key]) || 0
    }
  }
  return 0
}

function bsonText(value: unknown): string {
  if (typeof value === 'string') return value
  if (typeof value === 'number') return String(value)
  return ''
}

function Pager({ page, totalPages, total, noun, onPage }: {
  page: number
  totalPages: number
  total: number
  noun: string
  onPage: (page: number) => void
}) {
  return (
    <div className="row between" style={{ padding: '10px 14px', borderBottom: '1px solid var(--border)' }}>
      <span className="muted">
        Showing page <strong style={{ color: 'var(--text)' }}>{fmt.int(page)}</strong> of{' '}
        <strong style={{ color: 'var(--text)' }}>{fmt.int(totalPages)}</strong> (
        <strong style={{ color: 'var(--text)' }}>{fmt.int(total)}</strong> {noun})
      </span>
      <div className="row" style={{ gap: 4 }}>
        <button type="button" className="icon-btn" title="Previous page" aria-label="Previous page" disabled={page <= 1} style={{ opacity: page <= 1 ? 0.35 : 1 }} onClick={() => onPage(page - 1)}>
          <ChevronLeft />
        </button>
        <button type="button" className="icon-btn" title="Next page" aria-label="Next page" disabled={page >= totalPages} style={{ opacity: page >= totalPages ? 0.35 : 1 }} onClick={() => onPage(page + 1)}>
          <ChevronRight />
        </button>
      </div>
    </div>
  )
}

function DetailRow({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="row" style={{ alignItems: 'flex-start' }}>
      <span className="muted" style={{ width: 90, flex: 'none', fontWeight: 600 }}>{label}</span>
      <span className="grow" style={{ wordBreak: 'break-word' }}>{children}</span>
    </div>
  )
}

function VoucherDetails({ rawId }: { rawId: string }) {
  // The WPF screen calls the string overload: GetVoucherAsync(selectedItem.RawId, orgId).
  const detail = useAsync(() => rpc<VoucherDetail | null>('VoucherExplorerService', 'GetVoucherAsync', { rawId }), [rawId])

  if (detail.loading) return <Loading label="Loading voucher…" />
  if (detail.error) return <div style={{ padding: 18 }}><LoadError message={detail.error} onRetry={detail.reload} /></div>
  const v = detail.data
  if (!v) return <Empty title="Voucher not found">It may have been removed since the list was loaded.</Empty>

  const ledgerEntries = v.ledgerEntries ?? []
  const inventory = v.inventory ?? []
  const gst = v.gst ?? []

  return (
    <div className="stack" style={{ padding: 18, gap: 16 }}>
      <h2 style={{ color: 'var(--teal)' }}>Voucher Details</h2>

      <div className="stack" style={{ gap: 4, background: 'var(--surface-2)', borderRadius: 'var(--radius-sm)', padding: 12 }}>
        <DetailRow label="Voucher No:">{v.voucherNumber}</DetailRow>
        <DetailRow label="Date:">{fmt.date(v.date)}</DetailRow>
        <DetailRow label="Narration:">{v.narration}</DetailRow>
      </div>

      <div className="stack" style={{ gap: 8 }}>
        <h3>Ledger Entries</h3>
        {ledgerEntries.length === 0 ? (
          <span className="muted small">No ledger entries are stored with this voucher.</span>
        ) : (
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr><th>Ledger</th><th className="num">Debit</th><th className="num">Credit</th></tr>
              </thead>
              <tbody>
                {ledgerEntries.map((e, i) => {
                  // Same reading of the stored entry as LedgerExplorerService: a negative "amount" is a debit.
                  const amount = bsonNumber(pick(e, 'amount'))
                  const debit = bsonNumber(pick(e, 'debitAmount', 'debit')) || (amount < 0 ? -amount : 0)
                  const credit = bsonNumber(pick(e, 'creditAmount', 'credit'))
                  return (
                    <tr key={i}>
                      <td>{bsonText(pick(e, 'ledgerName'))}</td>
                      <td className="num" style={{ color: 'var(--ok)' }}>{debit !== 0 ? `${fmt.money(debit)} Dr` : ''}</td>
                      <td className="num" style={{ color: 'var(--danger)' }}>{credit !== 0 ? `${fmt.money(credit)} Cr` : ''}</td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {inventory.length > 0 && (
        <div className="stack" style={{ gap: 8 }}>
          <h3>Inventory</h3>
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr><th>Stock item</th><th className="num">Qty</th><th className="num">Rate</th></tr>
              </thead>
              <tbody>
                {inventory.map((e, i) => (
                  <tr key={i}>
                    <td>{bsonText(pick(e, 'stockItemName', 'stockItem'))}</td>
                    <td className="num">{fmt.num(bsonNumber(pick(e, 'actualQuantity', 'qty')))}</td>
                    <td className="num">{fmt.money(bsonNumber(pick(e, 'rate')))}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {gst.length > 0 && (
        <div className="stack" style={{ gap: 8 }}>
          <h3>GST Breakdown</h3>
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr><th>Tax</th><th className="num">Rate</th><th className="num">Assessable value</th><th className="num">Tax amount</th></tr>
              </thead>
              <tbody>
                {gst.map((e, i) => (
                  <tr key={i}>
                    <td>{bsonText(pick(e, 'taxType'))}</td>
                    <td className="num">{fmt.percent(bsonNumber(pick(e, 'taxRate')), 2)}</td>
                    <td className="num">{fmt.money(bsonNumber(pick(e, 'assessableValue')))}</td>
                    <td className="num" style={{ fontWeight: 600 }}>{fmt.money(bsonNumber(pick(e, 'taxAmount')))}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      <div className="row between" style={{ borderTop: '1px solid var(--border)', paddingTop: 12 }}>
        <strong style={{ fontSize: 16 }}>Total Amount:</strong>
        <strong className="num" style={{ fontSize: 16, color: 'var(--teal)' }}>{fmt.money(v.totalAmount)}</strong>
      </div>
    </div>
  )
}

export default function VoucherExplorerPage() {
  const { session } = useSession()

  // What is typed / picked; applied only when Search is pressed, as in the Windows app.
  // Global Search opens this screen as /vouchers?search=<voucher number>. In that case the date
  // range starts empty, so the voucher is found whatever its date.
  const [params] = useSearchParams()
  const [initial] = useState<Filters>(() => {
    const preset = (params.get('search') ?? '').trim()
    return preset
      ? { search: preset, from: '', to: '' }
      : { search: '', from: toInputDate(daysAgo(30)), to: toInputDate(new Date()) }
  })
  const [search, setSearch] = useState(initial.search)
  const [from, setFrom] = useState(initial.from)
  const [to, setTo] = useState(initial.to)

  const [query, setQuery] = useState<{ filters: Filters; page: number }>({ filters: initial, page: 1 })
  const [selectedId, setSelectedId] = useState<string | null>(null)

  const { filters, page } = query
  const list = useAsync(
    () =>
      rpc<Paged<VoucherListItem>>('VoucherExplorerService', 'SearchVouchersAsync', {
        search: escapeRegex(filters.search),
        // Local wall-clock times; the service converts them to UTC. The To date covers the whole day.
        from: filters.from ? `${filters.from}T00:00:00` : null,
        to: filters.to ? `${filters.to}T23:59:59.999` : null,
        skip: (page - 1) * PAGE_SIZE,
        limit: PAGE_SIZE
      }),
    [filters.search, filters.from, filters.to, page]
  )

  const submit = (e: FormEvent): void => {
    e.preventDefault()
    setSelectedId(null)
    setQuery({ filters: { search: search.trim(), from, to }, page: 1 })
    list.reload()
  }

  const items = list.data?.item1 ?? []
  const total = list.data?.item2 ?? 0
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE))
  const notMongo = !!session?.databaseType && session.databaseType.toLowerCase() !== 'mongodb'

  return (
    <div className="page fill">
      <Card>
        <form className="row wrap" style={{ alignItems: 'flex-end' }} onSubmit={submit}>
          <div className="grow" style={{ minWidth: 220 }}>
            <Field label="Search Vouchers">
              <input className="input" placeholder="Voucher number…" value={search} onChange={(e) => setSearch(e.target.value)} />
            </Field>
          </div>
          <div style={{ width: 170 }}>
            <Field label="From Date">
              <input className="input" type="date" value={from} max={to || undefined} onChange={(e) => setFrom(e.target.value)} />
            </Field>
          </div>
          <div style={{ width: 170 }}>
            <Field label="To Date">
              <input className="input" type="date" value={to} min={from || undefined} onChange={(e) => setTo(e.target.value)} />
            </Field>
          </div>
          <Button variant="primary" type="submit" busy={list.loading && !!list.data}>
            <Search /> Search
          </Button>
        </form>
      </Card>

      <div className="grid grow" style={{ gridTemplateColumns: 'minmax(0, 3fr) minmax(340px, 2fr)', minHeight: 0 }}>
        <Card flush style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
          <Pager page={page} totalPages={totalPages} total={total} noun="vouchers" onPage={(p) => setQuery({ filters, page: p })} />
          {list.error ? (
            <div className="stack" style={{ padding: 18 }}>
              <LoadError message={list.error} onRetry={list.reload} />
              {notMongo && (
                <Notice tone="info">
                  Voucher Explorer reads the MongoDB copy of your vouchers. The saved database is {session?.databaseType}.
                </Notice>
              )}
            </div>
          ) : !list.data ? (
            <Loading label="Loading vouchers…" />
          ) : items.length === 0 ? (
            <Empty title="No vouchers found">Try a different voucher number or date range, or run a synchronization.</Empty>
          ) : (
            <div className="table-wrap" style={{ flex: 1, opacity: list.loading ? 0.6 : 1 }}>
              <table className="table">
                <thead>
                  <tr><th>Voucher No</th><th>Date</th><th className="num">Amount</th><th>Narration</th></tr>
                </thead>
                <tbody>
                  {items.map((v) => (
                    <tr
                      key={v.rawId}
                      className={v.rawId === selectedId ? 'clickable selected' : 'clickable'}
                      tabIndex={0}
                      onClick={() => setSelectedId(v.rawId)}
                      onKeyDown={(e) => e.key === 'Enter' && setSelectedId(v.rawId)}
                    >
                      <td>{v.voucherNumber}</td>
                      <td style={{ whiteSpace: 'nowrap' }}>{fmt.date(v.date)}</td>
                      <td className="num">{fmt.money(v.amount)}</td>
                      <td style={{ wordBreak: 'break-word' }}>{v.narration}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </Card>

        <Card flush style={{ overflow: 'auto', minHeight: 0 }}>
          {selectedId ? <VoucherDetails key={selectedId} rawId={selectedId} /> : <Empty title="No voucher selected">Select a voucher to see its entries.</Empty>}
        </Card>
      </div>
    </div>
  )
}
