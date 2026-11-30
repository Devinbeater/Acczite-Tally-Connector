import { useState } from 'react'
import { ExternalLink, RefreshCw } from 'lucide-react'
import { daysLeftText, useLicense, type License } from '../lib/license'
import { useSession } from '../lib/session'
import { fmt } from '../lib/format'
import { Badge, Button, Card, LoadError, Loading, Notice, Stat, useDialogs } from '../components/ui'

interface Plan {
  name: string
  tagline: string
  /** Price text and what it buys; null when the server did not send a price. */
  price: string | null
  period: string | null
  recommended?: boolean
  action: string
  /** Page that takes the payment. */
  payUrl: string
}

function plansFor(license: License): Plan[] {
  return license.packages.map((p) => ({
    name: p.name,
    tagline: p.description ?? '',
    price: p.price !== null ? fmt.moneyWhole(p.price) : null,
    period: p.months === null ? null : p.months === 1 ? 'for 1 month' : p.months === 12 ? 'for 1 year' : `for ${p.months} months`,
    recommended: license.planName !== null && p.name.toLowerCase() === license.planName.toLowerCase(),
    action: license.status === 'expired' ? `Pay for ${p.name}` : `Renew with ${p.name}`,
    payUrl: p.payUrl ?? license.renewUrl
  }))
}

export default function SubscriptionPage() {
  const { session } = useSession()
  const { license, loading, error, reload } = useLicense()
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
      const next = await reload()
      if (!next) return
      if (next.status === 'expired') {
        await dialogs.alert('Not renewed yet', 'The licence still shows as expired. If you have just paid, wait a minute and check again. If it stays expired, contact Acczite support with your payment receipt.', 'warn')
      } else {
        setPaying(false)
        const until = next.expiresAt ? ` It is valid until ${fmt.date(next.expiresAt)}.` : ''
        await dialogs.alert('Licence active', `Your licence is active.${until}`, 'ok')
      }
    } finally {
      setChecking(false)
    }
  }

  if (!license && loading) return <Loading label="Checking your licence…" />
  if (!license) return <LoadError message={error ?? 'The licence could not be checked.'} onRetry={() => void reload()} />

  const expired = license.status === 'expired' || session?.isTrialExpired === true
  const badge = expired ? <Badge tone="danger">Expired</Badge> : license.status === 'expiring' ? <Badge tone="warn">Expiring soon</Badge> : <Badge tone="ok">Active</Badge>
  const plans = plansFor(license)
  // Packages and prices come only from the Acczite server; none are built into the app.
  const packagesUnavailable = plans.length === 0

  return (
    <div className="page">
      <Card
        title={<div className="row"><h2>Your licence</h2>{badge}</div>}
        actions={<Button size="small" busy={checking} onClick={() => void checkAgain()}><RefreshCw />Check again</Button>}
      >
        <div className="stack">
          <div className="grid cols-3">
            <Stat label="Package" value={license.planName ?? '—'} />
            <Stat label="Valid until" value={license.expiresAt ? fmt.date(license.expiresAt) : '—'} />
            <Stat label="Time left" value={daysLeftText(license) ?? '—'} tone={expired ? 'danger' : license.status === 'expiring' ? 'warn' : undefined} />
          </div>

          {expired ? (
            <Notice tone="danger">
              <strong>Your licence has expired.</strong> Everything already synced stays readable. New syncs start again as soon as you pay for the next package below.
            </Notice>
          ) : license.status === 'expiring' ? (
            <Notice tone="warn">Renew before the date above to keep syncing without a break.</Notice>
          ) : license.source === 'account' ? (
            <Notice tone="info">
              Your licence is active. The expiry date is not available for this account here yet; it is shown in your Acczite account on the website.
            </Notice>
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
        <h2>{expired ? 'Pay for your next package' : 'Renew or change your package'}</h2>
        <p className="muted">
          Payment is made on the Acczite website, signed in with the same account. Three steps: choose a package, pay in the browser, come back and press Check again.
        </p>
      </div>

      {packagesUnavailable ? (
        <Notice
          tone="warn"
          action={<Button size="small" busy={checking} onClick={() => void checkAgain()}><RefreshCw />Retry</Button>}
        >
          <strong>Subscription packages are not available right now.</strong>
          <div>
            The package list could not be loaded from the Acczite server. Try again, or contact your Acczite administrator to
            renew. You can also sign in on the{' '}
            <a href={license.renewUrl} onClick={(e) => { e.preventDefault(); void pay(license.renewUrl) }}>Acczite website</a>.
          </div>
        </Notice>
      ) : (
        <div className="grid cols-3">
          {plans.map((plan) => (
            <Card key={plan.name} style={plan.recommended ? { borderColor: 'var(--gold)', borderWidth: 2 } : undefined}>
              <div className="stack">
                <div className="row between">
                  <h2>{plan.name}</h2>
                  {plan.recommended && <Badge tone="teal">YOUR PACKAGE</Badge>}
                </div>
                {plan.tagline && <span className="muted">{plan.tagline}</span>}
                {plan.price && (
                  <div><span style={{ fontSize: 28, fontWeight: 600 }}>{plan.price}</span>{plan.period && <span className="muted"> {plan.period}</span>}</div>
                )}
                <Button variant={plan.recommended ? 'primary' : 'default'} block onClick={() => void pay(plan.payUrl)}>
                  {plan.action}<ExternalLink />
                </Button>
              </div>
            </Card>
          ))}
        </div>
      )}
    </div>
  )
}
