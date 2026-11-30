import { useEffect, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { Building2, CheckCircle2, CircleDashed, TriangleAlert, XCircle } from 'lucide-react'
import { api, errorMessage } from '../lib/api'
import { useSession } from '../lib/session'
import { useAsync } from '../lib/useAsync'
import { Button, Card, Field, LoadError, Loading, Notice } from '../components/ui'

type HostingType = 'local' | 'tpca' | 'tally-aws' | 'third-party'

interface TallyConfig {
  host: string
  xmlPort: number
  odbcPort: number
  hostingType: HostingType
}

interface DiagnosticStep {
  id: string
  label: string
  result: 'ok' | 'warn' | 'fail' | 'skipped'
  detail: string
}

interface Diagnosis {
  host: string
  port: number
  isRemote: boolean
  outcome: string
  summary: string
  steps: DiagnosticStep[]
  companies: string[]
  selectedCompany: string | null
}

const HOSTING: { id: HostingType; label: string }[] = [
  { id: 'local', label: 'TallyPrime on this computer' },
  { id: 'tpca', label: 'TallyPrime Cloud Access (official, in a browser)' },
  { id: 'tally-aws', label: 'TallyPrime powered by AWS (older official hosting)' },
  { id: 'third-party', label: 'Other cloud hosting / Windows server' }
]

/** Hosting types reached through a port forwarded to this computer, so the host stays local. */
const FORWARDED: HostingType[] = ['local', 'tpca', 'tally-aws']

interface DbSummary {
  configured: boolean
  dbType: string
  server: string
  database: string
  hasMongoUri: boolean
}

type Status = { tone: 'ok' | 'warn' | 'danger' | 'muted'; text: string }

export default function SettingsPage() {
  const navigate = useNavigate()
  const { refresh } = useSession()
  const config = useAsync(() => api.get<TallyConfig>('/config/tally'), [])
  const database = useAsync(() => api.get<DbSummary>('/config/database'), [])

  const [host, setHost] = useState('127.0.0.1')
  const [xmlPort, setXmlPort] = useState('9000')
  const [odbcPort, setOdbcPort] = useState('9000')
  const [hostingType, setHostingType] = useState<HostingType>('local')
  const [diagnosis, setDiagnosis] = useState<Diagnosis | null>(null)
  const [status, setStatus] = useState<Status>({ tone: 'muted', text: 'Not tested yet' })
  const [busy, setBusy] = useState<'xml' | 'odbc' | 'save' | null>(null)
  const [companies, setCompanies] = useState<string[] | null>(null)
  const [selectedCompany, setSelectedCompany] = useState<string | null>(null)

  useEffect(() => {
    if (!config.data) return
    setHost(config.data.host)
    setXmlPort(String(config.data.xmlPort))
    setOdbcPort(String(config.data.odbcPort))
    setHostingType(config.data.hostingType ?? 'local')
  }, [config.data])

  /** Saves the connection settings; returns false (with a status message) if they are invalid. */
  const save = async (): Promise<boolean> => {
    const xml = Number(xmlPort)
    const odbc = Number(odbcPort)
    if (!Number.isInteger(xml) || !Number.isInteger(odbc)) {
      setStatus({ tone: 'danger', text: 'Ports must be whole numbers.' })
      return false
    }
    try {
      await api.put('/config/tally', { host: host.trim() || '127.0.0.1', xmlPort: xml, odbcPort: odbc, hostingType })
      return true
    } catch (e) {
      setStatus({ tone: 'danger', text: errorMessage(e) })
      return false
    }
  }

  const saveOnly = async (): Promise<void> => {
    setBusy('save')
    if (await save()) setStatus({ tone: 'ok', text: 'Tally connection settings saved.' })
    await refresh().catch(() => undefined)
    setBusy(null)
  }

  const changeHosting = (next: HostingType): void => {
    setHostingType(next)
    setDiagnosis(null)
    // Official hosting is reached through Tally's own client on this computer.
    if (FORWARDED.includes(next)) setHost('127.0.0.1')
  }

  const testXml = async (): Promise<void> => {
    setBusy('xml')
    setCompanies(null)
    setDiagnosis(null)
    try {
      if (!(await save())) return
      setStatus({ tone: 'warn', text: 'Checking the connection to Tally…' })
      const result = await api.post<Diagnosis>('/tally/diagnose')
      setDiagnosis(result)
      const tone = result.outcome === 'ready' ? 'ok' : result.outcome === 'no-company' || result.outcome === 'busy' ? 'warn' : 'danger'
      setStatus({ tone, text: result.summary })
      if (result.outcome === 'ready') {
        setCompanies(result.companies)
        setSelectedCompany(result.selectedCompany)
      }
      await refresh().catch(() => undefined)
    } catch (e) {
      setStatus({ tone: 'danger', text: errorMessage(e) })
    } finally {
      setBusy(null)
    }
  }

  const testOdbc = async (): Promise<void> => {
    setBusy('odbc')
    try {
      if (!(await save())) return
      setStatus({ tone: 'warn', text: 'Checking Tally ODBC…' })
      const result = await api.post<{ ok: boolean; port: number }>('/tally/test-odbc')
      setStatus(result.ok
        ? { tone: 'ok', text: `ODBC connection succeeded (port ${result.port})` }
        : { tone: 'danger', text: 'ODBC connection failed.' })
      await refresh().catch(() => undefined)
    } catch (e) {
      setStatus({ tone: 'danger', text: errorMessage(e) })
    } finally {
      setBusy(null)
    }
  }

  const chooseCompany = async (name: string): Promise<void> => {
    try {
      await api.post('/tally/company', { name })
      setSelectedCompany(name)
      setStatus({ tone: 'ok', text: `Selected company: ${name}` })
      await refresh().catch(() => undefined)
    } catch (e) {
      setStatus({ tone: 'danger', text: errorMessage(e) })
    }
  }

  if (config.loading) return <Loading />
  if (config.error) return <LoadError message={config.error} onRetry={config.reload} />

  const remote = !['127.0.0.1', 'localhost', '::1', ''].includes(host.trim().toLowerCase())

  return (
    <div className="page" style={{ maxWidth: 900 }}>
      <Card title="Tally connection">
        <div className="stack">
          <Field label="Where does Tally run?">
            <select className="select" style={{ maxWidth: 420 }} value={hostingType} onChange={(e) => changeHosting(e.target.value as HostingType)}>
              {HOSTING.map((h) => <option key={h.id} value={h.id}>{h.label}</option>)}
            </select>
          </Field>

          <HostingGuide type={hostingType} />

          <div className="grid cols-3">
            <Field label="Tally host" hint={FORWARDED.includes(hostingType) ? '127.0.0.1: Tally is reached on this computer.' : 'Server name or IP address, without http:// or a port.'}>
              <input className="input" value={host} onChange={(e) => setHost(e.target.value)} spellCheck={false} />
            </Field>
            <Field label="XML (HTTP) port" hint={hostingType === 'tpca' || hostingType === 'tally-aws' ? 'Use the port shown in the VCC client.' : undefined}>
              <input className="input" inputMode="numeric" value={xmlPort} onChange={(e) => setXmlPort(e.target.value)} />
            </Field>
            <Field label="ODBC port">
              <input className="input" inputMode="numeric" value={odbcPort} onChange={(e) => setOdbcPort(e.target.value)} />
            </Field>
          </div>

          {remote && (
            <Notice tone="warn">
              Tally's HTTP interface has no password and is not encrypted. Only point this at another machine over a private
              network, VPN or port-forward you control, and restrict that port to this computer's address.
            </Notice>
          )}

          <div className="row wrap">
            <Button variant="primary" busy={busy === 'xml'} disabled={busy !== null} onClick={() => void testXml()}>Test connection</Button>
            <Button busy={busy === 'odbc'} disabled={busy !== null} onClick={() => void testOdbc()}>Test ODBC</Button>
            <Button busy={busy === 'save'} disabled={busy !== null} onClick={() => void saveOnly()}>Save</Button>
          </div>

          <div className="row" role="status">
            <span className={`dot ${status.tone === 'muted' ? '' : status.tone}`} />
            <span>{status.text}</span>
          </div>

          {diagnosis && diagnosis.outcome !== 'busy' && (
            <div className="list">
              {diagnosis.steps.map((step) => (
                <div key={step.id} className="list-item" style={{ alignItems: 'flex-start' }}>
                  <StepIcon result={step.result} />
                  <div className="grow">
                    <strong>{step.label}</strong>
                    <div className="small muted">{step.detail}</div>
                  </div>
                </div>
              ))}
            </div>
          )}

          {companies && (
            <div className="stack">
              <span className="label">Companies in Tally</span>
              {companies.length === 0 ? (
                <span className="muted">No companies found (open a company in Tally).</span>
              ) : (
                <div className="list" style={{ maxHeight: 220 }}>
                  {companies.map((name) => (
                    <div
                      key={name}
                      className={name === selectedCompany ? 'list-item selectable selected' : 'list-item selectable'}
                      role="button"
                      tabIndex={0}
                      onClick={() => void chooseCompany(name)}
                      onKeyDown={(e) => e.key === 'Enter' && void chooseCompany(name)}
                    >
                      <Building2 size={16} />
                      {name}
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
        </div>
      </Card>

      <Card title="Database" actions={<Button onClick={() => navigate('/database')}>Edit connection</Button>}>
        {database.loading ? (
          <Loading />
        ) : database.error ? (
          <LoadError message={database.error} onRetry={database.reload} />
        ) : database.data?.configured ? (
          <div className="row wrap">
            <span className="dot ok" />
            <span>
              {database.data.dbType}
              {database.data.dbType === 'MongoDB' ? ' connection saved' : ` — ${database.data.database} on ${database.data.server}`}
            </span>
          </div>
        ) : (
          <span className="muted">No database is configured yet.</span>
        )}
      </Card>
    </div>
  )
}

function StepIcon({ result }: { result: DiagnosticStep['result'] }) {
  const style = { flex: 'none', marginTop: 2 } as const
  if (result === 'ok') return <CheckCircle2 size={17} color="var(--ok)" style={style} aria-label="Passed" />
  if (result === 'warn') return <TriangleAlert size={17} color="var(--warn)" style={style} aria-label="Warning" />
  if (result === 'fail') return <XCircle size={17} color="var(--danger)" style={style} aria-label="Failed" />
  return <CircleDashed size={17} color="var(--muted)" style={style} aria-label="Not checked" />
}

/** What the customer has to set up for each kind of Tally hosting. Acczite never asks for Tally.NET credentials. */
function HostingGuide({ type }: { type: HostingType }) {
  if (type === 'local') {
    return (
      <Notice tone="info">
        In TallyPrime, open F1 (Help) &gt; Settings &gt; Connectivity, set "TallyPrime acts as" to Both or Server, and note the
        port. Keep the company open while syncing.
      </Notice>
    )
  }

  if (type === 'tpca' || type === 'tally-aws') {
    return (
      <Notice tone={type === 'tpca' ? 'warn' : 'info'}>
        <strong>Acczite connects through Tally's own VCC client on this Windows computer.</strong> It cannot be installed inside
        the hosted Tally, and it never needs your Tally.NET password or Secure PIN.
        <ol style={{ margin: '8px 0 0', paddingLeft: 18 }}>
          <li>In the Tally Self Service Portal, enable "Sync with Local Applications" for your user.</li>
          <li>Install VCC Client 1.2 or later on this computer and sign in to it.</li>
          <li>Start "Sync with Local Apps" in VCC and wait for it to show Started.</li>
          <li>Open TallyPrime in the cloud and load your company.</li>
          <li>Enter the port shown under Sync Connectivity Information below, then test.</li>
        </ol>
        {type === 'tpca' && (
          <div style={{ marginTop: 8 }}>
            Tally's help pages disagree on whether this option is available on Cloud Access accounts yet. If you cannot find
            it in the portal, ask Tally to enable it for your account.
          </div>
        )}
      </Notice>
    )
  }

  return (
    <Notice tone="info">
      Two ways to connect, depending on what your hosting provider allows:
      <ol style={{ margin: '8px 0 0', paddingLeft: 18 }}>
        <li>Install Acczite inside the hosted Windows session, next to Tally, and keep the host as 127.0.0.1. This is the most reliable.</li>
        <li>Or enter the server address here, after the provider has opened the Tally port to this computer's IP address only, or over a VPN.</li>
      </ol>
    </Notice>
  )
}
