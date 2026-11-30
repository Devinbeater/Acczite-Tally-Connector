import { useCallback, useEffect, useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { ArrowLeft, ArrowRight, Building2, Check, CheckCircle2, CircleDashed, Play, Square, TriangleAlert, XCircle } from 'lucide-react'
import { api, errorMessage } from '../lib/api'
import { useSession } from '../lib/session'
import { useSync, type SyncResult } from '../lib/sync'
import { fmt, toInputDate } from '../lib/format'
import { prefs } from '../lib/prefs'
import { SYNC_PERIODS, periodStart, startSync, type SyncPeriod } from '../lib/quickSync'
import { useGuide } from '../components/Tour'
import { SyncBlockedNotice, useLicenceRefusal, useSyncBlocked } from '../components/LicenceGate'
import { Button, Card, Field, Loading, Notice, Progress, Stat } from '../components/ui'
import DatabaseConnectionPage from './DatabaseConnectionPage'

const STEPS = ['Database', 'Tally', 'Choose data', 'Sync'] as const

interface DbSummary {
  configured: boolean
  dbType: string
  server: string
  database: string
}

interface TallyConfig {
  host: string
  xmlPort: number
  odbcPort: number
  hostingType: string
}

interface Diagnosis {
  outcome: string
  summary: string
  steps: { id: string; label: string; result: 'ok' | 'warn' | 'fail' | 'skipped'; detail: string }[]
  companies: string[]
  selectedCompany: string | null
}

interface TallyCollections {
  connected: boolean
  statusMessage: string
  collections: { name: string; count: number | null }[]
}

/** What the user chose on step 3; step 4 runs it. */
interface Plan {
  everything: boolean
  collections: string[]
  period: SyncPeriod
  customFrom: string
  customTo: string
  background: boolean
}

export default function SetupWizardPage() {
  const { session } = useSession()

  // Open on the first step that still needs doing. Tally counts as done only once a company is chosen.
  const [step, setStep] = useState(() => (!session?.hasDatabaseConfig ? 0 : !session.isTallyConnected || !session.tallyCompanyName ? 1 : 2))
  const [reached, setReached] = useState(step)
  const [plan, setPlan] = useState<Plan>({
    everything: true,
    collections: [],
    period: 'this-fy',
    customFrom: '',
    customTo: toInputDate(new Date()),
    background: true
  })

  const go = useCallback((next: number) => {
    setStep(next)
    setReached((r) => Math.max(r, next))
  }, [])

  return (
    <div className="page" style={{ maxWidth: 980 }}>
      <div>
        <h2>Set up Acczite in four steps</h2>
        <p className="muted">Each step checks itself before you move on. You can leave and come back at any time from Setup Guide in the menu.</p>
      </div>

      <ol className="steps" aria-label="Setup progress">
        {STEPS.map((label, i) => {
          const state = i < step ? 'done' : i === step ? 'current' : ''
          return (
            <li key={label} className={state} aria-current={i === step ? 'step' : undefined}>
              <button type="button" className="step-btn" disabled={i > reached || i === step} onClick={() => setStep(i)}>
                <span className="step-num">{i < step ? <Check /> : i + 1}</span>
                <span className="step-label">{label}</span>
              </button>
            </li>
          )
        })}
      </ol>

      {step === 0 && <DatabaseStep onNext={() => go(1)} />}
      {step === 1 && <TallyStep onBack={() => setStep(0)} onNext={() => go(2)} />}
      {step === 2 && <ChooseStep plan={plan} onChange={setPlan} onBack={() => setStep(1)} onNext={() => go(3)} />}
      {step === 3 && <SyncStep plan={plan} onBack={() => setStep(2)} />}
    </div>
  )
}

// ── Step 1: database ─────────────────────────────────────────────────────────

function DatabaseStep({ onNext }: { onNext: () => void }) {
  const { session } = useSession()
  const [summary, setSummary] = useState<DbSummary | null>(null)
  const [editing, setEditing] = useState(!session?.hasDatabaseConfig)
  const [savedNote, setSavedNote] = useState<string | null>(null)

  useEffect(() => {
    if (editing) return
    let cancelled = false
    api
      .get<DbSummary>('/config/database')
      .then((s) => {
        if (cancelled) return
        setSummary(s)
        if (!s.configured) setEditing(true)
      })
      .catch(() => !cancelled && setEditing(true))
    return () => {
      cancelled = true
    }
  }, [editing])

  if (editing) {
    return (
      <div className="stack">
        <Notice tone="info">
          <strong>Step 1: where should your Tally data be stored?</strong> Enter your own database details. Use Test Connection
          first; Save &amp; Continue creates any missing tables and moves to the next step.
        </Notice>
        <DatabaseConnectionPage
          onSaved={(message) => {
            setSavedNote(message)
            setEditing(false)
          }}
        />
      </div>
    )
  }

  if (!summary) return <Loading label="Checking the saved database…" />

  return (
    <Card title="Step 1: database">
      <div className="stack">
        <Notice tone="ok">
          <strong>Your database is connected.</strong>{' '}
          {summary.dbType}{summary.dbType === 'MongoDB' ? '' : `: ${summary.database} on ${summary.server}`}
          {savedNote && <div>{savedNote}</div>}
        </Notice>
        <div className="row between">
          <Button onClick={() => setEditing(true)}>Use a different database</Button>
          <Button variant="primary" onClick={onNext}>Continue<ArrowRight /></Button>
        </div>
      </div>
    </Card>
  )
}

// ── Step 2: Tally ────────────────────────────────────────────────────────────

function TallyStep({ onBack, onNext }: { onBack: () => void; onNext: () => void }) {
  const navigate = useNavigate()
  const { refresh } = useSession()
  const [config, setConfig] = useState<TallyConfig | null>(null)
  const [port, setPort] = useState('9000')
  const [checking, setChecking] = useState(false)
  const [diagnosis, setDiagnosis] = useState<Diagnosis | null>(null)
  const [company, setCompany] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  const check = useCallback(async (current: TallyConfig, xmlPortText: string) => {
    const xmlPort = Number(xmlPortText)
    if (!Number.isInteger(xmlPort) || xmlPort < 1 || xmlPort > 65535) {
      setError('The port must be a whole number between 1 and 65535.')
      return
    }
    setChecking(true)
    setError(null)
    setDiagnosis(null)
    try {
      // Only the port is changed here; host, ODBC port and hosting type stay as saved.
      const saved = await api.put<TallyConfig>('/config/tally', { ...current, xmlPort })
      setConfig(saved)
      const result = await api.post<Diagnosis>('/tally/diagnose')
      setDiagnosis(result)
      if (result.outcome === 'ready') {
        const chosen = result.selectedCompany ?? result.companies[0] ?? null
        setCompany(chosen)
        if (chosen && chosen !== result.selectedCompany) await api.post('/tally/company', { name: chosen })
      }
      await refresh().catch(() => undefined)
    } catch (e) {
      setError(errorMessage(e))
    } finally {
      setChecking(false)
    }
  }, [refresh])

  // Load the saved settings and test straight away: most users have Tally on this computer on port 9000.
  useEffect(() => {
    let cancelled = false
    api
      .get<TallyConfig>('/config/tally')
      .then((c) => {
        if (cancelled) return
        setConfig(c)
        setPort(String(c.xmlPort))
        void check(c, String(c.xmlPort))
      })
      .catch((e: unknown) => !cancelled && setError(errorMessage(e)))
    return () => {
      cancelled = true
    }
  }, [check])

  const chooseCompany = async (name: string): Promise<void> => {
    try {
      await api.post('/tally/company', { name })
      setCompany(name)
      await refresh().catch(() => undefined)
    } catch (e) {
      setError(errorMessage(e))
    }
  }

  const ready = diagnosis?.outcome === 'ready'
  const tone = !diagnosis ? 'info' : ready ? 'ok' : diagnosis.outcome === 'no-company' || diagnosis.outcome === 'busy' ? 'warn' : 'danger'

  return (
    <Card title="Step 2: connect Tally">
      <div className="stack">
        <Notice tone="info">
          <strong>Before you check:</strong>
          <ol style={{ margin: '6px 0 0', paddingLeft: 18 }}>
            <li>Open TallyPrime and load the company you want to sync.</li>
            <li>In TallyPrime press F1 (Help), then Settings, then Connectivity. Set "TallyPrime acts as" to Both or Server.</li>
            <li>Note the port shown there (usually 9000) and enter it below.</li>
          </ol>
        </Notice>

        <div className="row wrap" style={{ alignItems: 'flex-end' }}>
          <div style={{ width: 160 }}>
            <Field label="Tally port">
              <input className="input" inputMode="numeric" value={port} onChange={(e) => setPort(e.target.value)} disabled={checking || !config} />
            </Field>
          </div>
          <Button variant="primary" busy={checking} disabled={!config} onClick={() => config && void check(config, port)}>
            {checking ? 'Checking Tally…' : 'Check connection'}
          </Button>
          <Button variant="ghost" onClick={() => navigate('/settings')}>Tally is on another computer or in the cloud</Button>
        </div>

        {error && <Notice tone="danger">{error}</Notice>}

        {diagnosis && (
          <>
            <Notice tone={tone}><strong>{diagnosis.summary}</strong></Notice>
            {diagnosis.outcome !== 'busy' && (
              <div className="list">
                {diagnosis.steps.map((s) => (
                  <div key={s.id} className="list-item" style={{ alignItems: 'flex-start' }}>
                    <StepIcon result={s.result} />
                    <div className="grow">
                      <strong>{s.label}</strong>
                      <div className="small muted">{s.detail}</div>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </>
        )}

        {ready && diagnosis.companies.length > 0 && (
          <div className="stack">
            <span className="label">Company to sync</span>
            <div className="list" style={{ maxHeight: 200 }}>
              {diagnosis.companies.map((name) => (
                <label key={name} className={name === company ? 'list-item selectable selected' : 'list-item selectable'}>
                  <input type="radio" name="company" checked={name === company} onChange={() => void chooseCompany(name)} style={{ accentColor: 'var(--teal)' }} />
                  <Building2 size={16} />
                  {name}
                </label>
              ))}
            </div>
          </div>
        )}

        <div className="row between">
          <Button onClick={onBack}><ArrowLeft />Back</Button>
          <Button variant="primary" disabled={!ready} onClick={onNext} title={ready ? undefined : 'Tally must answer before you can continue'}>
            Continue<ArrowRight />
          </Button>
        </div>
      </div>
    </Card>
  )
}

function StepIcon({ result }: { result: 'ok' | 'warn' | 'fail' | 'skipped' }) {
  const style = { flex: 'none', marginTop: 2 } as const
  if (result === 'ok') return <CheckCircle2 size={17} color="var(--ok)" style={style} aria-label="Passed" />
  if (result === 'warn') return <TriangleAlert size={17} color="var(--warn)" style={style} aria-label="Warning" />
  if (result === 'fail') return <XCircle size={17} color="var(--danger)" style={style} aria-label="Failed" />
  return <CircleDashed size={17} color="var(--muted)" style={style} aria-label="Not checked" />
}

// ── Step 3: what to sync ─────────────────────────────────────────────────────

function ChooseStep({ plan, onChange, onBack, onNext }: { plan: Plan; onChange: (plan: Plan) => void; onBack: () => void; onNext: () => void }) {
  const [tally, setTally] = useState<TallyCollections | null>(null)
  const [loading, setLoading] = useState(false)
  const [picked, setPicked] = useState<string[] | null>(null)

  // Applied outside the loader so it always works on the latest plan.
  useEffect(() => {
    if (!picked) return
    setPicked(null)
    if (plan.collections.length === 0) onChange({ ...plan, collections: picked })
  }, [picked, plan, onChange])

  const loadCollections = useCallback(async () => {
    setLoading(true)
    try {
      const result = await api.get<TallyCollections>('/tally/collections')
      setTally(result)
      // Start with everything ticked; unticking a few is quicker than ticking most.
      setPicked(result.collections.map((c) => c.name))
    } catch (e) {
      setTally({ connected: false, statusMessage: errorMessage(e), collections: [] })
    } finally {
      setLoading(false)
    }
  }, [])

  // The list is only fetched when the user wants to pick; "everything" needs no list.
  useEffect(() => {
    if (!plan.everything && !tally && !loading) void loadCollections()
  }, [plan.everything, tally, loading, loadCollections])

  const names = useMemo(() => tally?.collections.map((c) => c.name) ?? [], [tally])
  const toggle = (name: string): void =>
    onChange({ ...plan, collections: plan.collections.includes(name) ? plan.collections.filter((n) => n !== name) : [...plan.collections, name] })

  const datesWrong = plan.period === 'custom' && (!plan.customFrom || !plan.customTo || plan.customFrom > plan.customTo)
  const nothingPicked = !plan.everything && plan.collections.length === 0
  const period = SYNC_PERIODS.find((p) => p.id === plan.period)

  return (
    <Card title="Step 3: choose what to sync">
      <div className="stack">
        <div className="grid cols-2">
          <label className={plan.everything ? 'choice selected' : 'choice'}>
            <input type="radio" name="scope" checked={plan.everything} onChange={() => onChange({ ...plan, everything: true })} />
            <div>
              <strong>Everything (recommended)</strong>
              <div className="small muted">Ledgers, groups, stock, vouchers and every other collection Tally reports. Nothing to pick.</div>
            </div>
          </label>
          <label className={!plan.everything ? 'choice selected' : 'choice'}>
            <input type="radio" name="scope" checked={!plan.everything} onChange={() => onChange({ ...plan, everything: false })} />
            <div>
              <strong>Let me choose</strong>
              <div className="small muted">Tick only the Tally collections you want.</div>
            </div>
          </label>
        </div>

        {!plan.everything && (
          loading ? (
            <Loading label="Reading collections from Tally…" />
          ) : !tally?.connected ? (
            <Notice tone="danger" action={<Button size="small" onClick={() => void loadCollections()}>Try again</Button>}>
              {tally?.statusMessage ?? 'Tally is not reachable.'}
            </Notice>
          ) : names.length === 0 ? (
            <Notice tone="warn" action={<Button size="small" onClick={() => void loadCollections()}>Try again</Button>}>{tally.statusMessage}</Notice>
          ) : (
            <div className="stack">
              <div className="row between">
                <label className="check">
                  <input
                    type="checkbox"
                    checked={plan.collections.length === names.length}
                    onChange={(e) => onChange({ ...plan, collections: e.target.checked ? names : [] })}
                  />
                  Select all
                </label>
                <span className="small muted">{plan.collections.length} of {names.length} selected</span>
              </div>
              <div className="list" style={{ maxHeight: 240 }}>
                {tally.collections.map((c) => (
                  <label key={c.name} className={plan.collections.includes(c.name) ? 'list-item selectable selected' : 'list-item selectable'}>
                    <input type="checkbox" checked={plan.collections.includes(c.name)} onChange={() => toggle(c.name)} style={{ accentColor: 'var(--teal)' }} />
                    <span className="grow">{c.name}</span>
                    {c.count !== null && <span className="small muted num">{fmt.int(c.count)}</span>}
                  </label>
                ))}
              </div>
            </div>
          )
        )}

        <div className="grid cols-2">
          <Field label="How far back?" hint={period?.hint}>
            <select className="select" value={plan.period} onChange={(e) => onChange({ ...plan, period: e.target.value as SyncPeriod })}>
              {SYNC_PERIODS.filter((p) => p.id !== 'changes').map((p) => <option key={p.id} value={p.id}>{p.label}</option>)}
            </select>
          </Field>
          {plan.period === 'custom' && (
            <div className="grid cols-2">
              <Field label="From">
                <input className="input" type="date" value={plan.customFrom} max={plan.customTo || undefined} onChange={(e) => onChange({ ...plan, customFrom: e.target.value })} />
              </Field>
              <Field label="To">
                <input className="input" type="date" value={plan.customTo} min={plan.customFrom || undefined} onChange={(e) => onChange({ ...plan, customTo: e.target.value })} />
              </Field>
            </div>
          )}
        </div>

        <label className="switch">
          <input type="checkbox" checked={plan.background} onChange={(e) => onChange({ ...plan, background: e.target.checked })} />
          Keep syncing new Tally entries in the background while Acczite is open
        </label>

        {datesWrong && <Notice tone="warn">Pick both dates, with the start date on or before the end date.</Notice>}
        {nothingPicked && !loading && tally?.connected && names.length > 0 && <Notice tone="warn">Tick at least one collection, or choose Everything.</Notice>}

        <div className="row between">
          <Button onClick={onBack}><ArrowLeft />Back</Button>
          <Button variant="primary" disabled={datesWrong || nothingPicked} onClick={onNext}>Continue<ArrowRight /></Button>
        </div>
      </div>
    </Card>
  )
}

// ── Step 4: first sync ───────────────────────────────────────────────────────

function SyncStep({ plan, onBack }: { plan: Plan; onBack: () => void }) {
  const navigate = useNavigate()
  const { startTour } = useGuide()
  const { state, lastResult, acknowledgeResult } = useSync()
  const [starting, setStarting] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const blocked = useSyncBlocked()
  const explainRefusal = useLicenceRefusal()
  const [result, setResult] = useState<SyncResult | null>(null)

  // The result is taken here so the other sync screens do not announce it a second time.
  useEffect(() => {
    if (!lastResult) return
    setResult(lastResult)
    acknowledgeResult()
  }, [lastResult, acknowledgeResult])

  const syncing = state?.isSyncing ?? false
  const from = periodStart(plan.period, plan.customFrom)
  const to = plan.period === 'custom' ? plan.customTo : toInputDate(new Date())

  const start = async (): Promise<void> => {
    setStarting(true)
    setError(null)
    setResult(null)
    try {
      await api.put('/sync/continuous', { enabled: plan.background })
      await startSync({ from, to, collections: plan.everything ? [] : plan.collections })
    } catch (e) {
      // A licence refusal gets its own dialog; the notice above the buttons already explains it.
      if (!(await explainRefusal(e))) setError(errorMessage(e))
    } finally {
      setStarting(false)
    }
  }

  const finish = (tour: boolean): void => {
    prefs.set('setup.done', '1')
    navigate('/dashboard')
    // Let the dashboard appear before the tour points at the menu.
    if (tour) window.setTimeout(startTour, 300)
  }

  const succeeded = result?.outcome === 'completed' || result?.outcome === 'empty'

  return (
    <Card title="Step 4: run the first sync">
      <div className="stack">
        <div className="grid cols-3">
          <Stat label="Data" value={plan.everything ? 'Everything' : `${plan.collections.length} collections`} />
          <Stat label="From" value={from ? fmt.date(`${from}T00:00:00`) : 'Last sync'} />
          <Stat label="To" value={fmt.date(`${to}T00:00:00`)} />
        </div>

        <SyncBlockedNotice />

        {error && (
          <Notice tone="danger">
            {error}
          </Notice>
        )}

        {(syncing || result) && (
          <div className="stack">
            <div>
              <strong>{state?.currentStage ?? 'Starting…'}</strong>
              <div className="muted">{state?.currentStageDetail}</div>
            </div>
            <Progress value={syncing ? state?.progressPercent ?? 0 : succeeded ? 100 : state?.progressPercent ?? 0} indeterminate={syncing && (state?.isProgressIndeterminate ?? false)} />
            <div className="grid cols-3">
              <Stat label="Fetched" value={fmt.int(state?.fetchedCount)} />
              <Stat label="Saved" value={fmt.int(state?.savedCount)} />
              <Stat label="Skipped" value={fmt.int(state?.skippedCount)} />
            </div>
          </div>
        )}

        {result && !syncing && (
          result.outcome === 'completed' ? (
            <Notice tone="ok"><strong>First sync finished.</strong> {fmt.int(result.totalRecordsSynced)} records are now in your database.</Notice>
          ) : result.outcome === 'empty' ? (
            <Notice tone="info">{result.message ?? 'Tally reported no records for this period.'} Try a longer period if you expected data.</Notice>
          ) : result.outcome === 'cancelled' ? (
            <Notice tone="warn">{result.message ?? 'The sync was cancelled.'}</Notice>
          ) : (
            <Notice tone="danger" action={<Button size="small" onClick={() => navigate('/sync/run')}>Open sync details</Button>}>
              <strong>The sync did not finish.</strong> {result.message}
            </Notice>
          )
        )}

        <div className="row between wrap">
          <Button onClick={onBack} disabled={syncing}><ArrowLeft />Back</Button>
          <div className="row wrap">
            {syncing && <Button variant="danger" onClick={() => void api.post('/sync/cancel').catch((e: unknown) => setError(errorMessage(e)))}><Square />Cancel</Button>}
            {succeeded ? (
              <>
                <Button onClick={() => finish(false)}>Go to dashboard</Button>
                <Button variant="primary" onClick={() => finish(true)}>Take a quick tour</Button>
              </>
            ) : (
              <>
                {!syncing && <Button variant="ghost" onClick={() => finish(false)}>Skip for now</Button>}
                <Button variant="primary" busy={starting} disabled={syncing || blocked} onClick={() => void start()}>
                  <Play />{syncing ? 'Sync running…' : result ? 'Try again' : 'Start sync'}
                </Button>
              </>
            )}
          </div>
        </div>
      </div>
    </Card>
  )
}
