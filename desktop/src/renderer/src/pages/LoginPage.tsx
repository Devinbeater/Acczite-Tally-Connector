import { useState, type FormEvent } from 'react'
import logo from '../logo.jpg'
import { useSession } from '../lib/session'
import { errorMessage } from '../lib/api'
import { Button, Field, Notice } from '../components/ui'

export function LoginPage() {
  const { login } = useSession()
  const [identifier, setIdentifier] = useState('')
  const [password, setPassword] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const submit = async (event: FormEvent): Promise<void> => {
    event.preventDefault()
    if (!identifier.trim() || !password) {
      setError('Please enter both Email/Phone and Password.')
      return
    }
    setBusy(true)
    setError(null)
    try {
      await login(identifier.trim(), password)
    } catch (e) {
      setError(errorMessage(e))
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="login">
      <section className="login-art">
        <div className="rule" />
        <h1>Your Tally books, synced and ready to explore.</h1>
        <p>Connect TallyPrime, keep your database up to date in the background, and review vouchers, ledgers and reports from one place.</p>
      </section>

      <form className="login-form" onSubmit={(e) => void submit(e)}>
        <div className="brand">
          <img src={logo} alt="" />
          <span>ACCZITE</span>
        </div>
        <div>
          <h1>Sign in to your workspace</h1>
          <p className="muted">Use your Acczite account.</p>
        </div>

        {error && (
          <Notice tone="danger">
            {error}
          </Notice>
        )}

        <Field label="Email or phone">
          <input className="input" autoFocus autoComplete="username" value={identifier} onChange={(e) => setIdentifier(e.target.value)} disabled={busy} />
        </Field>
        <Field label="Password">
          <input className="input" type="password" autoComplete="current-password" value={password} onChange={(e) => setPassword(e.target.value)} disabled={busy} />
        </Field>

        <Button variant="primary" block busy={busy} type="submit">
          {busy ? 'Authenticating…' : 'Login to workspace'}
        </Button>

        <p className="small muted">
          Need a licence?{' '}
          <a href="https://acczite.in" onClick={(e) => { e.preventDefault(); void window.acczite.openExternal('https://acczite.in') }}>
            Visit acczite.in
          </a>
        </p>
      </form>
    </div>
  )
}
