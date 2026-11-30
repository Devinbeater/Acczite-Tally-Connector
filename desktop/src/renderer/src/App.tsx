import { useEffect, useState } from 'react'
import { HashRouter } from 'react-router-dom'
import type { EngineStatus } from '../../shared/bridge'
import { SessionProvider, useSession } from './lib/session'
import { SyncProvider } from './lib/sync'
import { LicenseProvider } from './lib/license'
import { Button, DialogProvider, Loading, Notice } from './components/ui'
import { Shell } from './components/Shell'
import { LoginPage } from './pages/LoginPage'

export function App() {
  const [status, setStatus] = useState<EngineStatus>({ state: 'starting' })

  useEffect(() => {
    void window.acczite.status().then(setStatus)
    return window.acczite.onStatus(setStatus)
  }, [])

  if (status.state === 'starting') return <Loading full label="Starting the sync engine…" />

  if (status.state === 'stopped') {
    return (
      <div className="center full">
        <div style={{ maxWidth: 520, width: '100%' }} className="stack">
          <Notice tone="danger">
            <strong>The sync engine is not running.</strong>
            <div>{status.reason}</div>
          </Notice>
          <div>
            <Button variant="primary" onClick={() => void window.acczite.restartEngine().then(setStatus)}>Start again</Button>
          </div>
        </div>
      </div>
    )
  }

  // Remounting on every engine start drops state that belonged to the previous process.
  return (
    <DialogProvider>
      <SessionProvider>
        <Gate />
      </SessionProvider>
    </DialogProvider>
  )
}

function Gate() {
  const { session, restoring } = useSession()

  if (restoring) return <Loading full label="Restoring your session…" />
  if (!session?.isAuthenticated) return <LoginPage />

  return (
    <SyncProvider>
      <LicenseProvider>
        <HashRouter>
          <Shell />
        </HashRouter>
      </LicenseProvider>
    </SyncProvider>
  )
}
