import { useEffect, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { Folder } from 'lucide-react'
import { api, errorMessage } from '../lib/api'
import { useSession } from '../lib/session'
import { useAsync } from '../lib/useAsync'
import { Button, Card, Field, LoadError, Loading, Notice, useDialogs } from '../components/ui'

type DbType = 'MySQL' | 'SQL Server' | 'MongoDB'

interface SavedConfig {
  configured: boolean
  dbType: string
  server: string
  port: string
  database: string
  username: string
  hasPassword: boolean
  hasMongoUri: boolean
}

interface ProbeResult {
  ok: boolean
  engine: string
  database: string | null
  tables: string[]
  message: string | null
}

/**
 * `onSaved` is given by the setup guide: it takes over after a successful save,
 * so the page neither shows its own confirmation nor moves to the sync screen.
 */
export default function DatabaseConnectionPage({ onSaved }: { onSaved?: (message: string) => void }) {
  const navigate = useNavigate()
  const dialogs = useDialogs()
  const { refresh } = useSession()
  const saved = useAsync(() => api.get<SavedConfig>('/config/database'), [])

  const [dbType, setDbType] = useState<DbType>('MySQL')
  const [server, setServer] = useState('')
  const [port, setPort] = useState('')
  const [database, setDatabase] = useState('')
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [mongoUri, setMongoUri] = useState('')
  const [busy, setBusy] = useState<'test' | 'save' | null>(null)
  const [probe, setProbe] = useState<ProbeResult | null>(null)

  useEffect(() => {
    const s = saved.data
    if (!s) return
    if (s.dbType === 'MySQL' || s.dbType === 'SQL Server' || s.dbType === 'MongoDB') setDbType(s.dbType)
    setServer(s.server)
    setPort(s.port)
    setDatabase(s.database)
    setUsername(s.username)
  }, [saved.data])

  const isMongo = dbType === 'MongoDB'
  const sameTypeAsSaved = saved.data?.dbType === dbType
  const keepsPassword = sameTypeAsSaved && saved.data?.hasPassword === true
  const keepsUri = sameTypeAsSaved && saved.data?.hasMongoUri === true

  // Blank secrets are sent as null, which tells the engine to keep the saved value.
  const payload = () => ({
    dbType,
    server: isMongo ? '' : server.trim(),
    port: isMongo ? '' : port.trim(),
    database: isMongo ? '' : database.trim(),
    username: isMongo ? '' : username.trim(),
    password: isMongo ? '' : password === '' && keepsPassword ? null : password,
    mongoUri: isMongo ? (mongoUri.trim() === '' && keepsUri ? null : mongoUri.trim()) : ''
  })

  const test = async (): Promise<void> => {
    setBusy('test')
    setProbe(null)
    try {
      const result = await api.post<ProbeResult>('/config/database/test', payload())
      setProbe(result)
      if (!result.ok) await dialogs.alert('Connection Error', `Connection failed:\n\n${result.message ?? 'Unknown error.'}`, 'danger')
    } catch (e) {
      await dialogs.alert('Connection Error', errorMessage(e), 'danger')
    } finally {
      setBusy(null)
    }
  }

  const saveAndContinue = async (): Promise<void> => {
    setBusy('save')
    try {
      // Only settings that actually connect are saved.
      const result = await api.post<ProbeResult>('/config/database/test', payload())
      setProbe(result)
      if (!result.ok) {
        await dialogs.alert('Connection Error', `Could not connect with these details, so nothing was saved.\n\n${result.message ?? ''}`, 'danger')
        return
      }

      const savedResult = await api.put<{ ok: boolean; persisted: boolean }>('/config/database', payload())
      const schema = await api.post<{ ok: boolean; message: string }>('/config/database/ensure-schema')
      await refresh().catch(() => undefined)

      if (!schema.ok) {
        await dialogs.alert('Database Not Ready', schema.message, 'warn')
        return
      }

      const note = savedResult.persisted ? '' : '\n\nNote: this computer cannot store the settings securely, so they will be asked for again after a restart.'
      if (onSaved) {
        onSaved(`${schema.message}${note}`)
        return
      }
      await dialogs.alert('Database Configuration', `Database settings saved.\n\n${schema.message}${note}`, 'ok')
      navigate('/sync')
    } catch (e) {
      await dialogs.alert('Could not save', errorMessage(e), 'danger')
    } finally {
      setBusy(null)
    }
  }

  if (saved.loading) return <Loading />
  if (saved.error) return <LoadError message={saved.error} onRetry={saved.reload} />

  return (
    <div className="page" style={onSaved ? undefined : { maxWidth: 900 }}>
      <Card title="Database Configuration">
        <div className="stack">
          <p className="muted">Where synchronized records are stored. Your login is kept encrypted for your Windows account on this computer.</p>

          <Field label="Database type">
            <select className="select" style={{ maxWidth: 260 }} value={dbType} onChange={(e) => { setDbType(e.target.value as DbType); setProbe(null) }}>
              <option>MySQL</option>
              <option>SQL Server</option>
              <option>MongoDB</option>
            </select>
          </Field>

          {isMongo ? (
            <Field
              label="Connection URI"
              hint="e.g. mongodb://user:pass@localhost:27017/acczite — the name after the last / is the database (acczite_master if left out)."
            >
              <input
                className="input mono"
                type="password"
                autoComplete="off"
                spellCheck={false}
                value={mongoUri}
                placeholder={keepsUri ? 'Saved — leave blank to keep' : 'mongodb://…'}
                onChange={(e) => setMongoUri(e.target.value)}
              />
            </Field>
          ) : (
            <>
              <div className="grid cols-2">
                <Field label="Server / Host">
                  <input className="input" spellCheck={false} value={server} onChange={(e) => setServer(e.target.value)} />
                </Field>
                <Field label="Port number (optional)">
                  <input className="input" inputMode="numeric" value={port} placeholder={dbType === 'MySQL' ? '3306' : '1433'} onChange={(e) => setPort(e.target.value)} />
                </Field>
              </div>
              <Field label="Database name">
                <input className="input" spellCheck={false} value={database} onChange={(e) => setDatabase(e.target.value)} />
              </Field>
              <div className="grid cols-2">
                <Field label="Username" hint={dbType === 'SQL Server' ? 'Leave blank to use your Windows account.' : undefined}>
                  <input className="input" autoComplete="off" spellCheck={false} value={username} onChange={(e) => setUsername(e.target.value)} />
                </Field>
                <Field label="Password">
                  <input
                    className="input"
                    type="password"
                    autoComplete="new-password"
                    value={password}
                    placeholder={keepsPassword ? 'Saved — leave blank to keep' : ''}
                    onChange={(e) => setPassword(e.target.value)}
                  />
                </Field>
              </div>
            </>
          )}

          <div className="row">
            <Button busy={busy === 'test'} disabled={busy !== null} onClick={() => void test()}>Test Connection</Button>
            <Button variant="primary" busy={busy === 'save'} disabled={busy !== null} onClick={() => void saveAndContinue()}>Save &amp; Continue</Button>
          </div>
        </div>
      </Card>

      {probe?.ok && (
        <Card title={isMongo ? `Available collections in ${probe.database ?? ''}` : 'Available tables'}>
          <div className="stack">
            <Notice tone="ok">Connection established successfully.</Notice>
            {probe.tables.length === 0 ? (
              <span className="muted">{probe.message ?? 'Nothing found yet. Tables are created when you save.'}</span>
            ) : (
              <div className="list" style={{ maxHeight: 260 }}>
                {probe.tables.map((name) => (
                  <div key={name} className="list-item"><Folder size={15} />{name}</div>
                ))}
              </div>
            )}
          </div>
        </Card>
      )}
    </div>
  )
}
