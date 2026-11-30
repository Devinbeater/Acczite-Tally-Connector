import { useEffect, useState, type ReactNode } from 'react'
import { useSearchParams } from 'react-router-dom'
import { ChevronLeft, ChevronRight } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { fmt } from '../lib/format'
import { Card, Empty, Field, LoadError, Loading, Notice } from '../components/ui'

// Services/Explorer/LedgerExplorerService.cs
interface LedgerListItem {
  id: string
  rawId: string
  name: string
  parentGroup: string
  openingBalance: number
  totalDebit: number
  totalCredit: number
  closingBalance: number
}

interface LedgerEntry {
  date: string
  voucherNumber: string
  narration: string
  debit: number
  credit: number
}

interface LedgerDetail {
  name: string
  parentGroup: string
  openingBalance: number
  closingBalance: number
  entries: LedgerEntry[]
}

interface Paged<T> {
  item1: T[]
  item2: number
}

const PAGE_SIZE = 50
const SEARCH_DELAY_MS = 300

/** The service treats the search text as a regular expression; send it as literal text. */
function escapeRegex(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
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

function LedgerDetails({ rawId }: { rawId: string }) {
  // The WPF screen calls the string overload: GetLedgerDetailsAsync(selectedItem.RawId, orgId).
  const detail = useAsync(() => rpc<LedgerDetail | null>('LedgerExplorerService', 'GetLedgerDetailsAsync', { rawId }), [rawId])

  if (detail.loading) return <Loading label="Loading ledger…" />
  if (detail.error) return <div style={{ padding: 18 }}><LoadError message={detail.error} onRetry={detail.reload} /></div>
  const ledger = detail.data
  if (!ledger) return <Empty title="Ledger not found">It may have been removed since the list was loaded.</Empty>

  const entries = ledger.entries ?? []

  return (
    <div className="stack" style={{ padding: 18, gap: 16 }}>
      <h2 style={{ color: 'var(--teal)', wordBreak: 'break-word' }}>{ledger.name}</h2>

      <div className="stack" style={{ gap: 4, background: 'var(--surface-2)', borderRadius: 'var(--radius-sm)', padding: 12 }}>
        <DetailRow label="Group:">{ledger.parentGroup}</DetailRow>
        <DetailRow label="Opening:">{fmt.money(ledger.openingBalance)}</DetailRow>
        <DetailRow label="Closing:">{fmt.money(ledger.closingBalance)}</DetailRow>
      </div>

      <div className="stack" style={{ gap: 8 }}>
        <h3>Recent Transactions</h3>
        {entries.length === 0 ? (
          <span className="muted small">No transactions found for this ledger.</span>
        ) : (
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr><th>Voucher</th><th className="num">Debit</th><th className="num">Credit</th></tr>
              </thead>
              <tbody>
                {entries.map((e, i) => (
                  <tr key={i}>
                    <td>
                      <div className="muted small">{fmt.date(e.date)}</div>
                      <div style={{ fontWeight: 600 }}>{e.voucherNumber}</div>
                    </td>
                    <td className="num" style={{ color: 'var(--ok)' }}>{e.debit !== 0 ? `${fmt.money(e.debit)} Dr` : ''}</td>
                    <td className="num" style={{ color: 'var(--danger)' }}>{e.credit !== 0 ? `${fmt.money(e.credit)} Cr` : ''}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  )
}

export default function LedgerExplorerPage() {
  const { session } = useSession()
  // Global Search opens this screen as /ledgers?search=<text>.
  const [params] = useSearchParams()
  const [preset] = useState(() => (params.get('search') ?? '').trim())
  const [text, setText] = useState(preset)
  const [query, setQuery] = useState({ search: preset, page: 1 })
  const [selectedId, setSelectedId] = useState<string | null>(null)

  // Search as you type, after a short pause. A new search goes back to page 1 and closes the detail pane.
  useEffect(() => {
    const next = text.trim()
    if (next === query.search) return
    const timer = setTimeout(() => {
      setSelectedId(null)
      setQuery({ search: next, page: 1 })
    }, SEARCH_DELAY_MS)
    return () => clearTimeout(timer)
  }, [text, query.search])

  const list = useAsync(
    () =>
      rpc<Paged<LedgerListItem>>('LedgerExplorerService', 'SearchLedgersAsync', {
        search: escapeRegex(query.search),
        skip: (query.page - 1) * PAGE_SIZE,
        limit: PAGE_SIZE
      }),
    [query.search, query.page]
  )

  const items = list.data?.item1 ?? []
  const total = list.data?.item2 ?? 0
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE))
  const notMongo = !!session?.databaseType && session.databaseType.toLowerCase() !== 'mongodb'

  return (
    <div className="page fill">
      <Card>
        <div style={{ maxWidth: 320 }}>
          <Field label="Search Ledgers">
            <input className="input" placeholder="Ledger name…" value={text} onChange={(e) => setText(e.target.value)} />
          </Field>
        </div>
      </Card>

      <div className="grid grow" style={{ gridTemplateColumns: 'minmax(0, 3fr) minmax(340px, 2fr)', minHeight: 0 }}>
        <Card flush style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
          <Pager page={query.page} totalPages={totalPages} total={total} noun="ledgers" onPage={(page) => setQuery({ ...query, page })} />
          {list.error ? (
            <div className="stack" style={{ padding: 18 }}>
              <LoadError message={list.error} onRetry={list.reload} />
              {notMongo && (
                <Notice tone="info">
                  Ledger Explorer reads the MongoDB copy of your ledgers. The saved database is {session?.databaseType}.
                </Notice>
              )}
            </div>
          ) : !list.data ? (
            <Loading label="Loading ledgers…" />
          ) : items.length === 0 ? (
            <Empty title="No ledgers found">
              {query.search ? 'Try a different name.' : 'Run a synchronization to bring ledgers in from Tally.'}
            </Empty>
          ) : (
            <div className="table-wrap" style={{ flex: 1, opacity: list.loading ? 0.6 : 1 }}>
              <table className="table">
                <thead>
                  <tr><th>Ledger Name</th><th>Parent Group</th><th className="num">Opening Bal</th><th className="num">Closing Bal</th></tr>
                </thead>
                <tbody>
                  {items.map((l) => (
                    <tr
                      key={l.rawId}
                      className={l.rawId === selectedId ? 'clickable selected' : 'clickable'}
                      tabIndex={0}
                      onClick={() => setSelectedId(l.rawId)}
                      onKeyDown={(e) => e.key === 'Enter' && setSelectedId(l.rawId)}
                    >
                      <td style={{ wordBreak: 'break-word' }}>{l.name}</td>
                      <td>{l.parentGroup}</td>
                      <td className="num">{fmt.money(l.openingBalance)}</td>
                      <td className="num">{fmt.money(l.closingBalance)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </Card>

        <Card flush style={{ overflow: 'auto', minHeight: 0 }}>
          {selectedId ? <LedgerDetails key={selectedId} rawId={selectedId} /> : <Empty title="No ledger selected">Select a ledger to see its recent transactions.</Empty>}
        </Card>
      </div>
    </div>
  )
}
