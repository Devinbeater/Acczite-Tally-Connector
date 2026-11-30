import { useState } from 'react'
import { Check, ExternalLink, RefreshCw } from 'lucide-react'
import { daysLeftText, describeLicence, STATUS_LABEL, useLicense, type License, type LicensePackage } from '../lib/license'
import { fmt } from '../lib/format'
import { Badge, Button, Card, LoadError, Loading, Notice, Stat, useDialogs } from '../components/ui'

// Everything on this screen comes from the engine's licence decision (GET /license), which in
// turn comes from the Acczite server. No package, price, date or link is built into the app.

function priceText(p: LicensePackage): string | null {
  if (p.price === null) return null
  if (!p.currency) return fmt.num(p.price, 0)
  try {
    return new Intl.NumberFormat('en-IN', { style: 'currency', currency: p.currency, maximumFractionDigits: 0 }).format(p.price)
  } catch {
    return `${p.currency} ${fmt.num(p.price, 0)}`
  }
}

function periodText(months: number | null): string | null {
  if (months === null || months <= 0) return null
  if (months % 12 === 0) return months === 12 ? 'for 1 year' : `for ${months / 12} years`
  return months === 1 ? 'for 1 month' : `for ${months} months`
}

// Payment wording only where payment is the fix: no licence, expired or withdrawn.
// An unverified (offline) or over-the-computer-limit licence is still paid for.
function actionText(license: License, p: LicensePackage): string {
  if (license.status === 'none') return `Buy ${p.name}`
  if (license.status === 'expired' || license.status === 'revoked') return `Pay for ${p.name}`
  return `Renew with ${p.name}`
}

function packagesHeading(license: License): string {
  if (license.status === 'none') return 'Choose a package'
  if (license.status === 'expired' || license.status === 'revoked') return 'Pay for your next package'
  return 'Renew or change your package'
}

const badgeTone = (license: License): 'ok' | 'warn' | 'danger' =>
  !license.syncAllowed ? 'danger' : license.status === 'active' ? 'ok' : 'warn'

export default function SubscriptionPage() {
  const { license, loading, error, refresh } = useLicense()
  const dialogs = useDialogs()
  const [checking, setChecking] = useState(false)
  const [paying, setPaying] = useState(false)

  const pay = async (url: string): Promise<void> => {
    await window.acczite.openExternal(url)
    setPaying(true)
  }

  const checkAgain = async (): Promise<void> => {
    setChecking(true)
    try {
      const next = await refresh()
      if (!next) {
        await dialogs.alert('Could not check', 'The sync engine did not answer. Try again in a moment.', 'warn')
        return
      }
      if (next.lastCheckSucceeded === false) {
        await dialogs.alert('Acczite server not reached', `The licence could not be checked with the Acczite server just now. Check the internet connection and try again.${next.reason ? `\n\n${next.reason}` : ''}`, 'warn')
        return
      }
      const message = describeLicence(next)
      if (next.syncAllowed && (next.status === 'active' || next.status === 'expiring')) {
        setPaying(false)
        const until = next.expiresAt ? ` It is valid until ${fmt.date(next.expiresAt)}.` : ''
        await dialogs.alert('Licence active', `Your licence is active and syncing is allowed.${until}`, 'ok')
      } else if (message) {
        const hint = paying && !next.syncAllowed ? '\n\nIf you have just paid, wait a minute and check again. If nothing changes, contact Acczite support with your payment receipt.' : ''
        await dialogs.alert(message.title, `${message.text}${hint}`, message.tone === 'danger' ? 'danger' : 'warn')
      }
    } finally {
      setChecking(false)
    }
  }

  if (!license && loading) return <Loading label="Reading your licence…" />
  if (!license) return <LoadError message={error ?? 'The licence could not be read.'} onRetry={() => void checkAgain()} />

  const message = describeLicence(license)
  const firstCheckPending = license.lastCheckAt === null
  const anyPayLink = license.renewUrl !== null || license.packages.some((p) => p.payUrl !== null)

  return (
    <div className="page">
      <Card
        title={<div className="row"><h2>Your licence</h2><Badge tone={badgeTone(license)}>{STATUS_LABEL[license.status] ?? license.status}</Badge></div>}
        actions={<Button size="small" busy={checking} onClick={() => void checkAgain()}><RefreshCw />Check again</Button>}
      >
        <div className="stack">
          <div className="grid cols-3">
            <Stat label="Package" value={license.planName ?? '—'} />
            <Stat label="Valid until" value={license.expiresAt ? fmt.date(license.expiresAt) : '—'} />
            <Stat
              label="Time left"
              value={daysLeftText(license) ?? '—'}
              tone={license.status === 'expired' ? 'danger' : license.status === 'expiring' ? 'warn' : undefined}
            />
          </div>
          <div className="grid cols-3">
            <Stat label="Syncing" value={license.syncAllowed ? 'Allowed' : 'Stopped'} tone={license.syncAllowed ? 'ok' : 'danger'} />
            <Stat
              label="Computers"
              value={license.deviceLimit !== null ? `${license.devicesUsed ?? '—'} of ${license.deviceLimit}` : '—'}
              tone={license.status === 'device_limit' ? 'danger' : undefined}
            />
            <Stat
              label="Last checked"
              value={license.lastCheckAt ? fmt.dateTime(license.lastCheckAt) : 'Not yet'}
              tone={license.lastCheckSucceeded === false ? 'warn' : undefined}
              hint={
                license.lastCheckSucceeded === false
                  ? license.lastVerifiedAt ? `Server not reached. Last verified ${fmt.dateTime(license.lastVerifiedAt)}` : 'Server not reached'
                  : undefined
              }
            />
          </div>

          {firstCheckPending && license.syncAllowed ? (
            <Notice tone="info">The licence has not been checked with the Acczite server yet. This happens automatically after sign-in; you can also press Check again.</Notice>
          ) : message ? (
            <Notice tone={message.tone}><strong>{message.title}.</strong> {message.text}</Notice>
          ) : null}

          {paying && (
            <Notice
              tone="info"
              action={<Button size="small" variant="primary" busy={checking} onClick={() => void checkAgain()}>I have paid: check again</Button>}
            >
              The payment page opened in your browser. Finish the payment there, then come back and press the button.
            </Notice>
          )}
        </div>
      </Card>

      <div>
        <h2>{packagesHeading(license)}</h2>
        {anyPayLink && (
          <p className="muted">
            Payment is made on the Acczite website, signed in with the same account. Three steps: choose a package, pay in the browser, come back and press Check again.
          </p>
        )}
      </div>

      {license.packages.length === 0 ? (
        <Notice tone="warn" action={<Button size="small" busy={checking} onClick={() => void checkAgain()}><RefreshCw />Retry</Button>}>
          <strong>Subscription packages are not available right now.</strong>
          <div>
            The package list did not come from the Acczite server. Try again, or contact your Acczite administrator to renew.
            {license.renewUrl && (
              <>
                {' '}You can also renew on the{' '}
                <a href={license.renewUrl} onClick={(e) => { e.preventDefault(); void pay(license.renewUrl!) }}>Acczite website</a>.
              </>
            )}
          </div>
        </Notice>
      ) : (
        <div className="grid cols-3">
          {license.packages.map((p) => {
            const mine = license.planName !== null && p.name.toLowerCase() === license.planName.toLowerCase()
            const price = priceText(p)
            const period = periodText(p.durationMonths)
            const url = p.payUrl ?? license.renewUrl
            return (
              <Card key={p.code} style={mine ? { borderColor: 'var(--gold)', borderWidth: 2 } : undefined}>
                <div className="stack">
                  <div className="row between">
                    <h2>{p.name}</h2>
                    {mine && <Badge tone="teal">YOUR PACKAGE</Badge>}
                  </div>
                  {p.description && <span className="muted">{p.description}</span>}
                  {price ? (
                    <div><span style={{ fontSize: 28, fontWeight: 600 }}>{price}</span>{period && <span className="muted"> {period}</span>}</div>
                  ) : period ? (
                    <span className="muted">Valid {period}</span>
                  ) : null}
                  {(p.deviceLimit !== null || p.features.length > 0) && (
                    <div className="stack" style={{ gap: 6 }}>
                      {p.deviceLimit !== null && (
                        <div className="row" style={{ gap: 8 }}><Check size={16} color="var(--ok)" />{p.deviceLimit === 1 ? '1 computer' : `${p.deviceLimit} computers`}</div>
                      )}
                      {p.features.map((f) => (
                        <div key={f} className="row" style={{ gap: 8 }}><Check size={16} color="var(--ok)" />{f}</div>
                      ))}
                    </div>
                  )}
                  {url ? (
                    <Button variant={mine ? 'primary' : 'default'} block onClick={() => void pay(url)}>
                      {actionText(license, p)}<ExternalLink />
                    </Button>
                  ) : (
                    <span className="small muted">Payment for this package is not available in the app. Contact your Acczite administrator.</span>
                  )}
                </div>
              </Card>
            )
          })}
        </div>
      )}
    </div>
  )
}
