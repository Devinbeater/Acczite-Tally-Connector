import { useEffect, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { ChevronRight, Search } from 'lucide-react'
import { errorMessage, rpc } from '../lib/api'
import { useSession } from '../lib/session'
import { routeFor } from '../routes'
import { Badge, Button, Empty, LoadError, Loading, Notice } from '../components/ui'

// Services/Analytics/GlobalSearchService.cs
interface GlobalSearchResult {
  title: string | null
  subTitle: string | null
  /** Customer, Vendor, Ledger, Product, Transaction or Employee. */
  category: string | null
  /** "ledger:<guid>", "product:<guid>", "voucher:<guid>" or "employee:<mern id>". */
  detailActionId: string | null
  lastActivity: string | null
}

const MIN_LENGTH = 3
const DEBOUNCE_MS = 300

interface Target {
  path: string
  label: string
  search: string
  state: Record<string, unknown>
}

/** Where a result leads. The WPF screen only showed a message box with the action id. */
function targetFor(result: GlobalSearchResult): Target | null {
  const action = result.detailActionId ?? ''
  const separator = action.indexOf(':')
  if (separator < 0) return null
  const kind = action.slice(0, separator)
  const id = action.slice(separator + 1)
  const title = result.title ?? ''

  switch (kind) {
    case 'ledger':
      return { path: '/ledgers', label: 'Ledger Explorer', search: title, state: { search: title, ledgerId: id } }
    case 'product':
      return { path: '/inventory', label: 'Inventory Explorer', search: title, state: { search: title, stockItemId: id } }
    case 'voucher': {
      const number = title.replace(/^Voucher #/, '')
      return { path: '/vouchers', label: 'Voucher Explorer', search: number, state: { search: number, voucherId: id } }
    }
    case 'employee':
      return { path: '/hr', label: 'HR Management', search: title, state: { tab: 'employees', search: title, mernId: id } }
    default:
      return null
  }
}

function categoryTone(category: string | null): 'info' | 'teal' | 'ok' | 'warn' | undefined {
  switch (category) {
    case 'Customer': return 'ok'
    case 'Vendor': return 'warn'
    case 'Product': return 'teal'
    case 'Transaction': return 'info'
    case 'Employee': return 'info'
    default: return undefined
  }
}

export default function GlobalSearchPage() {
  const navigate = useNavigate()
  const { session, role } = useSession()
  const configured = session?.hasDatabaseConfig === true

  const [query, setQuery] = useState('')
  const [results, setResults] = useState<GlobalSearchResult[] | null>(null)
  const [searched, setSearched] = useState('')
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [attempt, setAttempt] = useState(0)
  const latest = useRef(0)
  const inputRef = useRef<HTMLInputElement>(null)

  useEffect(() => {
    inputRef.current?.focus()
  }, [])

  // Same rule as the service: nothing is searched until three characters are typed.
  const ready = configured && query.trim() !== '' && query.length >= MIN_LENGTH

  useEffect(() => {
    const id = ++latest.current
    setError(null)
    if (!ready) {
      setResults(null)
      setLoading(false)
      return
    }
    setLoading(true)
    const timer = window.setTimeout(() => {
      rpc<GlobalSearchResult[] | null>('GlobalSearchService', 'SearchAsync', { query })
        .then((list) => {
          if (id !== latest.current) return
          setResults(list ?? [])
          setSearched(query)
        })
        .catch((e: unknown) => {
          if (id !== latest.current) return
          setResults(null)
          setError(errorMessage(e))
        })
        .finally(() => {
          if (id === latest.current) setLoading(false)
        })
    }, DEBOUNCE_MS)
    return () => window.clearTimeout(timer)
  }, [query, ready, attempt])

  const open = (target: Target): void => {
    navigate(`${target.path}?search=${encodeURIComponent(target.search)}`, { state: target.state })
  }

  return (
    <div className="page" style={{ maxWidth: 860, margin: 0 }}>
      <p className="muted">Search across Accounting, Inventory, HR, and Cloud Operations.</p>

      <div style={{ position: 'relative' }}>
        <input
          ref={inputRef}
          className="input"
          style={{ height: 46, fontSize: 16, paddingRight: 44 }}
          placeholder="Search for customers, products, vouchers, or employees…"
          aria-label="Search"
          value={query}
          disabled={!configured}
          onChange={(e) => setQuery(e.target.value)}
        />
        <Search
          aria-hidden="true"
          style={{ position: 'absolute', right: 14, top: 13, width: 20, height: 20, color: 'var(--teal)', pointerEvents: 'none' }}
        />
      </div>

      {!configured ? (
        <Notice tone="warn" action={<Button size="small" onClick={() => navigate('/database')}>Database settings</Button>}>
          No database is configured yet, so there is nothing to search.
        </Notice>
      ) : error ? (
        <LoadError message={`Search failed: ${error}`} onRetry={() => setAttempt((n) => n + 1)} />
      ) : !ready ? (
        <Empty title="Start typing to search">Enter at least {MIN_LENGTH} characters of a ledger, stock item, voucher number or employee name.</Empty>
      ) : loading && results === null ? (
        <Loading label="Searching…" />
      ) : results === null ? (
        <Loading label="Searching…" />
      ) : results.length === 0 ? (
        <Empty title="No results">Nothing matches “{searched}”.</Empty>
      ) : (
        <div className="stack" style={{ opacity: loading ? 0.6 : 1 }}>
          {results.map((r, i) => {
            const target = targetFor(r)
            const allowed = target !== null && (routeFor(target.path)?.roles.includes(role) ?? false)
            const body = (
              <>
                <div className="grow">
                  <div style={{ fontSize: 16, fontWeight: 600, wordBreak: 'break-word' }}>{r.title}</div>
                  {r.subTitle && <div className="muted" style={{ fontSize: 13, marginTop: 2 }}>{r.subTitle}</div>}
                </div>
                {r.category && <Badge tone={categoryTone(r.category)}>{r.category}</Badge>}
                {allowed && <ChevronRight aria-hidden="true" style={{ width: 18, height: 18, color: 'var(--muted)', flex: 'none' }} />}
              </>
            )
            const key = r.detailActionId ?? `${r.title}-${i}`
            return allowed && target ? (
              <button
                key={key}
                type="button"
                className="card row"
                style={{ textAlign: 'left', cursor: 'pointer', padding: '14px 16px', width: '100%' }}
                title={`Open in ${target.label}`}
                onClick={() => open(target)}
              >
                {body}
              </button>
            ) : (
              <div key={key} className="card row" style={{ padding: '14px 16px' }}>
                {body}
              </div>
            )
          })}
        </div>
      )}
    </div>
  )
}
