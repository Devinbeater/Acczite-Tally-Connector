import { useCallback, useEffect, useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { ArrowLeft, ArrowLeftRight, ArrowRight, Folder, RefreshCw, Zap } from 'lucide-react'
import { api, errorMessage } from '../lib/api'
import { useSession } from '../lib/session'
import { useSync } from '../lib/sync'
import { fmt } from '../lib/format'
import { SYNC_PERIODS, periodStart, startSync, type SyncPeriod } from '../lib/quickSync'
import { Button, Card, Loading, Notice, useDialogs } from '../components/ui'
import { SyncBlockedNotice, useLicenceRefusal, useSyncBlocked } from '../components/LicenceGate'

interface TallyCollections {
  connected: boolean
  statusMessage: string
  companyName: string
  companies: string[]
  collections: { name: string; count: number | null }[]
}

interface DbTables {
  ok: boolean
  engine: string
  database: string | null
  tables: string[]
  message: string | null
}

export interface SyncRunSelection {
  collections: string[]
  tables: string[]
}

const DIRECTIONS = [
  { label: 'Tally → DB', icon: ArrowRight },
  { label: 'DB → Tally', icon: ArrowLeft },
  { label: 'Two-Way', icon: ArrowLeftRight }
] as const

export default function TallySyncPage() {
  const navigate = useNavigate()
  const dialogs = useDialogs()
  const { session } = useSession()
  // A sync started here, on another screen or in the background is already running.
  const syncRunning = useSync().state?.isSyncing ?? false

  const [tally, setTally] = useState<TallyCollections | null>(null)
  const [tallyLoading, setTallyLoading] = useState(true)
  const [companies, setCompanies] = useState<string[]>([])
  const [company, setCompany] = useState('')
  // Selection order matters: it is the order collections are synced in.
  const [selected, setSelected] = useState<string[]>([])
  const [tallySearch, setTallySearch] = useState('')

  const [db, setDb] = useState<DbTables | null>(null)
  const [dbLoading, setDbLoading] = useState(true)
  const [dbSelected, setDbSelected] = useState<Set<string>>(new Set())
  const [dbSearch, setDbSearch] = useState('')

  const [direction, setDirection] = useState(session?.syncDirection ?? 0)
  const [period, setPeriod] = useState<SyncPeriod>('changes')
  const [quickStarting, setQuickStarting] = useState(false)
  const blocked = useSyncBlocked()
  const explainRefusal = useLicenceRefusal()

  // One click: every collection Tally reports, for the chosen period. Progress is on the run screen.
  const syncEverything = async (): Promise<void> => {
    setQuickStarting(true)
    try {
      await startSync({ from: periodStart(period, ''), collections: [] })
      navigate('/sync/run')
    } catch (e) {
      if (!(await explainRefusal(e))) await dialogs.alert('Could not start', errorMessage(e), 'warn')
    } finally {
      setQuickStarting(false)
    }
  }

  const loadTally = useCallback(async (forCompany?: string) => {
    setTallyLoading(true)
    try {
      const result = await api.get<TallyCollections>('/tally/collections', { company: forCompany })
      setTally(result)
      if (!forCompany) setCompanies(result.companies)
      setCompany(result.companyName === 'None' ? '' : result.companyName)
      // Keep earlier picks that still exist, in their original order.
      setSelected((prev) => prev.filter((name) => result.collections.some((c) => c.name === name)))
    } catch (e) {
      setTally({ connected: false, statusMessage: errorMessage(e), companyName: 'None', companies: [], collections: [] })
    } finally {
      setTallyLoading(false)
    }
  }, [])

  const loadDb = useCallback(async () => {
    setDbLoading(true)
    try {
      const result = await api.get<DbTables>('/config/database/tables')
      setDb(result)
      setDbSelected(new Set(result.ok ? result.tables : []))
    } catch (e) {
      setDb({ ok: false, engine: '', database: null, tables: [], message: errorMessage(e) })
    } finally {
      setDbLoading(false)
    }
  }, [])

  useEffect(() => {
    void loadTally()
    void loadDb()
  }, [loadTally, loadDb])

  const changeDirection = (next: number): void => {
    setDirection(next)
    void api.post('/tally/direction', { direction: next }).catch(() => undefined)
  }

  const visibleCollections = useMemo(() => {
    const needle = tallySearch.trim().toLowerCase()
    return (tally?.collections ?? []).filter((c) => !needle || c.name.toLowerCase().includes(needle))
  }, [tally, tallySearch])

  const visibleTables = useMemo(() => {
    const needle = dbSearch.trim().toLowerCase()
    return (db?.tables ?? []).filter((t) => !needle || t.toLowerCase().includes(needle))
  }, [db, dbSearch])

  const toggleCollection = (name: string): void =>
    setSelected((prev) => (prev.includes(name) ? prev.filter((n) => n !== name) : [...prev, name]))

  const toggleTable = (name: string): void =>
    setDbSelected((prev) => {
      const next = new Set(prev)
      if (next.has(name)) next.delete(name)
      else next.add(name)
      return next
    })

  const allCollections = tally?.collections.map((c) => c.name) ?? []
  const allSelected = allCollections.length > 0 && selected.length === allCollections.length
  const allTablesSelected = (db?.tables.length ?? 0) > 0 && dbSelected.size === db?.tables.length

  const previewFields = async (): Promise<void> => {
    const first = selected[0]
    if (!first) {
      await dialogs.alert('No Selection', 'Select at least one Tally collection to preview.')
      return
    }
    try {
      const result = await api.get<{ fields: string[] }>('/tally/fields', { collection: first })
      await dialogs.alert(
        `Field Preview — ${first}`,
        result.fields.length > 0
          ? `Fields in "${first}":\n\n• ${result.fields.slice(0, 30).join('\n• ')}`
          : 'No fields returned. Ensure a company is open in Tally.'
      )
    } catch (e) {
      await dialogs.alert('Field Preview', errorMessage(e), 'danger')
    }
  }

  const next = async (): Promise<void> => {
    if (selected.length === 0) {
      await dialogs.alert('No Selection', 'Select at least one Tally collection before continuing.', 'warn')
      return
    }
    const state: SyncRunSelection = { collections: selected, tables: (db?.tables ?? []).filter((t) => dbSelected.has(t)) }
    navigate('/sync/run', { state })
  }

  const Direction = DIRECTIONS[direction]?.icon ?? ArrowRight

  return (
    <div className="page fill">
      <SyncBlockedNotice />
      <Card>
        <div className="row wrap between">
          <div className="grow" style={{ minWidth: 260 }}>
            <h2>Sync everything</h2>
            <span className="muted">All Tally collections in one go. {SYNC_PERIODS.find((p) => p.id === period)?.hint}</span>
          </div>
          <div className="row wrap">
            <select className="select" style={{ width: 240 }} aria-label="Period to sync" value={period} onChange={(e) => setPeriod(e.target.value as SyncPeriod)} disabled={quickStarting}>
              {SYNC_PERIODS.filter((p) => p.id !== 'custom').map((p) => <option key={p.id} value={p.id}>{p.label}</option>)}
            </select>
            <Button variant="primary" busy={quickStarting} disabled={tallyLoading || !tally?.connected || syncRunning || blocked} onClick={() => void syncEverything()}>
              <Zap />{syncRunning ? 'Sync running…' : 'Sync everything now'}
            </Button>
          </div>
        </div>
      </Card>

      <div className="row wrap between">
        <span className="muted">Or choose exactly what to sync below, then press Next.</span>
      </div>

      <div className="row wrap between">
        <div className="row wrap">
          <span className="label">Sync direction</span>
          <select className="select" style={{ width: 170 }} value={direction} onChange={(e) => changeDirection(Number(e.target.value))}>
            {DIRECTIONS.map((d, i) => <option key={d.label} value={i}>{d.label}</option>)}
          </select>
          {companies.length > 0 && (
            <>
              <span className="label">Company</span>
              <select className="select" style={{ width: 260 }} value={company} onChange={(e) => void loadTally(e.target.value)} disabled={tallyLoading}>
                {companies.map((c) => <option key={c}>{c}</option>)}
              </select>
            </>
          )}
        </div>
        <div className="row">
          <Button onClick={() => void previewFields()} disabled={tallyLoading}>Preview fields</Button>
          <Button onClick={() => void next()}>Next: run selected</Button>
        </div>
      </div>

      <div className="grid grow" style={{ gridTemplateColumns: 'minmax(0,1fr) 90px minmax(0,1fr)', minHeight: 0 }}>
        <Card
          style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}
          title={<div className="row"><span className={`dot ${tally?.connected ? 'ok' : 'danger'}`} /><h2>Tally collections</h2></div>}
          actions={<Button size="small" onClick={() => void loadTally()} disabled={tallyLoading}><RefreshCw />Refresh</Button>}
        >
          <div className="stack grow" style={{ minHeight: 0 }}>
            <span className="small muted">{tallyLoading ? 'Fetching collections from Tally…' : tally?.statusMessage}</span>
            <input className="input" placeholder="Search collections…" value={tallySearch} onChange={(e) => setTallySearch(e.target.value)} />
            <label className="check">
              <input type="checkbox" checked={allSelected} disabled={allCollections.length === 0} onChange={(e) => setSelected(e.target.checked ? allCollections : [])} />
              Select all
            </label>
            {tallyLoading ? (
              <Loading label="Contacting Tally…" />
            ) : !tally?.connected ? (
              <Notice tone="danger">{tally?.statusMessage ?? 'Tally is not reachable.'}</Notice>
            ) : (
              <div className="list grow">
                {visibleCollections.map((c) => {
                  const order = selected.indexOf(c.name)
                  return (
                    <label key={c.name} className={order >= 0 ? 'list-item selectable selected' : 'list-item selectable'}>
                      <input type="checkbox" checked={order >= 0} onChange={() => toggleCollection(c.name)} style={{ accentColor: 'var(--teal)' }} />
                      <span className="grow">{c.name}</span>
                      {c.count !== null && <span className="small muted num">{fmt.int(c.count)}</span>}
                      {order >= 0 && <span className="badge teal" title="Sync order">{order + 1}</span>}
                    </label>
                  )
                })}
                {visibleCollections.length === 0 && <div className="list-item muted">No collections match.</div>}
              </div>
            )}
          </div>
        </Card>

        <div className="center" style={{ padding: 0, color: 'var(--teal)' }}>
          <Direction size={34} />
          <strong className="small">{DIRECTIONS[direction]?.label}</strong>
        </div>

        <Card
          style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}
          title={<div className="row"><span className={`dot ${db?.ok ? 'ok' : 'danger'}`} /><h2>{db?.engine ? `${db.engine} ${db.engine === 'MongoDB' ? 'collections' : 'tables'}` : 'Database'}</h2></div>}
          actions={<Button size="small" onClick={() => void loadDb()} disabled={dbLoading}><RefreshCw />Reload</Button>}
        >
          <div className="stack grow" style={{ minHeight: 0 }}>
            <span className="small muted">{db?.ok ? `Connected${db.database ? ` to ${db.database}` : ''}` : ' '}</span>
            <input className="input" placeholder="Search tables…" value={dbSearch} onChange={(e) => setDbSearch(e.target.value)} />
            <label className="check">
              <input type="checkbox" checked={allTablesSelected} disabled={!db?.tables.length} onChange={(e) => setDbSelected(new Set(e.target.checked ? db?.tables ?? [] : []))} />
              Select all
            </label>
            {dbLoading ? (
              <Loading label="Reading database…" />
            ) : !db?.ok ? (
              <Notice tone="danger" action={<Button size="small" onClick={() => navigate('/database')}>Database settings</Button>}>
                {db?.message ?? 'Connection failed. Please check your database settings.'}
              </Notice>
            ) : (
              <div className="list grow">
                {visibleTables.map((t) => (
                  <label key={t} className={dbSelected.has(t) ? 'list-item selectable selected' : 'list-item selectable'}>
                    <input type="checkbox" checked={dbSelected.has(t)} onChange={() => toggleTable(t)} style={{ accentColor: 'var(--teal)' }} />
                    <Folder size={15} />
                    <span className="grow">{t}</span>
                  </label>
                ))}
                {visibleTables.length === 0 && <div className="list-item muted">{db.message ?? 'No tables match.'}</div>}
              </div>
            )}
          </div>
        </Card>
      </div>
    </div>
  )
}
