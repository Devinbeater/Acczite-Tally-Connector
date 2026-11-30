import { useState, type FormEvent } from 'react'
import { useSearchParams } from 'react-router-dom'
import { ChevronLeft, ChevronRight, RefreshCw } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { fmt } from '../lib/format'
import { Button, Card, Empty, LoadError, Loading } from '../components/ui'

// Services/Explorer/InventoryExplorerService.cs
interface StockItem {
  name: string
  stockGroup: string
  unit: string
  closingBalance: number
}

interface Paged<T> {
  item1: T[]
  item2: number
}

const PAGE_SIZE = 50

function escapeRegex(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

export default function InventoryExplorerPage() {
  const { session } = useSession()
  // Global Search opens this screen as /inventory?search=<text>.
  const [params] = useSearchParams()
  const [preset] = useState(() => (params.get('search') ?? '').trim())
  const [text, setText] = useState(preset)
  const [query, setQuery] = useState({ search: preset, page: 1 })

  // With MongoDB the service matches the text as a regular expression; with SQL it is a plain "contains".
  const isMongo = (session?.databaseType ?? '').toLowerCase() === 'mongodb'

  const list = useAsync(
    () =>
      rpc<Paged<StockItem>>('InventoryExplorerService', 'SearchStockItemsAsync', {
        search: isMongo ? escapeRegex(query.search) : query.search,
        skip: (query.page - 1) * PAGE_SIZE,
        limit: PAGE_SIZE
      }),
    [query.search, query.page, isMongo]
  )

  // Enter in the box and the Refresh button both apply the typed text and go back to page 1.
  const apply = (e?: FormEvent): void => {
    e?.preventDefault()
    setQuery({ search: text.trim(), page: 1 })
    list.reload()
  }

  const items = list.data?.item1 ?? []
  const total = list.data?.item2 ?? 0
  const totalPages = Math.max(1, Math.ceil(total / PAGE_SIZE))
  const { page } = query

  return (
    <div className="page fill">
      <form className="row wrap" onSubmit={apply}>
        <input
          className="input"
          style={{ maxWidth: 320 }}
          placeholder="Search items or stock groups, then press Enter…"
          aria-label="Search items"
          value={text}
          onChange={(e) => setText(e.target.value)}
        />
        <Button type="submit" busy={list.loading && !!list.data}>
          <RefreshCw /> Refresh
        </Button>
      </form>

      <Card flush className="grow" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
        <div className="row between" style={{ padding: '10px 14px', borderBottom: '1px solid var(--border)' }}>
          <span className="muted">
            Showing page <strong style={{ color: 'var(--text)' }}>{fmt.int(page)}</strong> of{' '}
            <strong style={{ color: 'var(--text)' }}>{fmt.int(totalPages)}</strong> (
            <strong style={{ color: 'var(--text)' }}>{fmt.int(total)}</strong> items)
          </span>
          <div className="row" style={{ gap: 4 }}>
            <button type="button" className="icon-btn" title="Previous page" aria-label="Previous page" disabled={page <= 1} style={{ opacity: page <= 1 ? 0.35 : 1 }} onClick={() => setQuery({ ...query, page: page - 1 })}>
              <ChevronLeft />
            </button>
            <button type="button" className="icon-btn" title="Next page" aria-label="Next page" disabled={page >= totalPages} style={{ opacity: page >= totalPages ? 0.35 : 1 }} onClick={() => setQuery({ ...query, page: page + 1 })}>
              <ChevronRight />
            </button>
          </div>
        </div>

        {list.error ? (
          <div style={{ padding: 18 }}>
            <LoadError message={`Failed to load inventory: ${list.error}`} onRetry={list.reload} />
          </div>
        ) : !list.data ? (
          <Loading label="Loading stock items…" />
        ) : items.length === 0 ? (
          <Empty title="No stock items found">
            {query.search ? 'Try a different item or stock group name.' : 'Run a synchronization to bring stock items in from Tally.'}
          </Empty>
        ) : (
          <div className="table-wrap" style={{ flex: 1, opacity: list.loading ? 0.6 : 1 }}>
            <table className="table">
              <thead>
                <tr><th>Item Name</th><th>Stock Group</th><th>Unit</th><th className="num">Closing Stock</th></tr>
              </thead>
              <tbody>
                {items.map((item, i) => (
                  <tr key={`${item.name}-${i}`}>
                    <td style={{ wordBreak: 'break-word' }}>{item.name}</td>
                    <td>{item.stockGroup}</td>
                    <td>{item.unit}</td>
                    <td className="num" style={{ fontWeight: 700, color: 'var(--teal)' }}>{fmt.num(item.closingBalance)}</td>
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
