import { createContext, useCallback, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'
import { api, EngineError, errorMessage } from './api'
import { fmt } from './format'

// Shapes from docs/LICENSING-CONTRACT.md section 5. The engine decides; the UI only presents.

export type LicenceStatus = 'active' | 'expiring' | 'expired' | 'revoked' | 'none' | 'device_limit' | 'unverified'

export interface LicensePackage {
  code: string
  name: string
  description: string | null
  price: number | null
  currency: string | null
  durationMonths: number | null
  deviceLimit: number | null
  features: string[]
  /** https only; null when the server sent none. */
  payUrl: string | null
}

export interface License {
  status: LicenceStatus
  /** The engine's decision. Never worked out in the UI. */
  syncAllowed: boolean
  enforcementEnabled: boolean
  planName: string | null
  expiresAt: string | null
  daysLeft: number | null
  lastVerifiedAt: string | null
  lastCheckAt: string | null
  lastCheckSucceeded: boolean | null
  graceEndsAt: string | null
  /** Customer-facing sentence from the engine (revoked, device_limit, unverified). */
  reason: string | null
  deviceLimit: number | null
  devicesUsed: number | null
  packages: LicensePackage[]
  /** https only; null hides pay and renew buttons. */
  renewUrl: string | null
}

interface LicenseContextValue {
  license: License | null
  /** True until the first answer (or failure) from the engine. */
  loading: boolean
  error: string | null
  /** Makes the engine ask the Acczite server now (POST /license/refresh). */
  refresh: () => Promise<License | null>
}

const LicenseContext = createContext<LicenseContextValue | null>(null)

/**
 * Reads the engine's licence decision once, then follows the `license` events the engine
 * publishes whenever the decision changes. No timer: the engine owns all re-checking.
 */
export function LicenseProvider({ children }: { children: ReactNode }) {
  const [license, setLicense] = useState<License | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    api
      .get<License>('/license')
      .then((l) => {
        if (cancelled) return
        setLicense(l)
        setError(null)
      })
      .catch((e: unknown) => {
        // 401 means signed out: there is no decision to show.
        if (!cancelled && !(e instanceof EngineError && e.status === 401)) setError(errorMessage(e))
      })
      .finally(() => {
        if (!cancelled) setLoading(false)
      })

    const unsubscribe = window.acczite.onEvent((event) => {
      if (event.type === 'license' && event.data) {
        setLicense(event.data as License)
        setError(null)
        setLoading(false)
      }
    })
    return () => {
      cancelled = true
      unsubscribe()
    }
  }, [])

  const refresh = useCallback(async (): Promise<License | null> => {
    try {
      const next = await api.post<License>('/license/refresh')
      setLicense(next)
      setError(null)
      return next
    } catch (e) {
      setError(errorMessage(e))
      return null
    }
  }, [])

  const value = useMemo(() => ({ license, loading, error, refresh }), [license, loading, error, refresh])
  return <LicenseContext.Provider value={value}>{children}</LicenseContext.Provider>
}

export function useLicense(): LicenseContextValue {
  const value = useContext(LicenseContext)
  if (!value) throw new Error('useLicense must be used inside LicenseProvider')
  return value
}

/** "3 days left", "expires today", "expired 2 days ago"; null when no date is known. */
export function daysLeftText(license: License | null): string | null {
  if (!license || license.daysLeft === null) return null
  const d = license.daysLeft
  if (license.status === 'expired') return d >= -1 ? 'expired' : `expired ${Math.abs(d)} days ago`
  if (d <= 0) return 'expires today'
  if (d === 1) return '1 day left'
  return `${d} days left`
}

export type Tone = 'ok' | 'info' | 'warn' | 'danger'

export const STATUS_LABEL: Record<LicenceStatus, string> = {
  active: 'Active',
  expiring: 'Expiring soon',
  expired: 'Expired',
  revoked: 'Withdrawn',
  none: 'No licence',
  device_limit: 'Computer limit reached',
  unverified: 'Not verified'
}

export interface LicenceMessage {
  tone: Tone
  title: string
  text: string
  /** Label for the button that opens the Subscription screen. */
  action: string
}

/**
 * The one place the UI words a licence decision: the banner, the Subscription screen and the
 * sync screens all use it. Blocked wording only when the engine says syncing is not allowed.
 * Returns null when there is nothing to say (active, or the first check has not finished yet).
 */
export function describeLicence(license: License | null): LicenceMessage | null {
  if (!license) return null
  const reason = license.reason ? ` ${license.reason}` : ''

  if (!license.syncAllowed) {
    switch (license.status) {
      case 'expired':
        return { tone: 'danger', title: 'Licence expired', action: 'Renew now', text: 'Your licence has expired. Everything already synced stays readable, but new syncs are stopped until you renew.' }
      case 'none':
        return { tone: 'danger', title: 'No licence', action: 'Choose a package', text: 'This account has no Tally connector licence yet. Choose a package to start syncing. Nothing is lost meanwhile.' }
      case 'revoked':
        return { tone: 'danger', title: 'Licence withdrawn', action: 'Open Subscription', text: `Your licence has been withdrawn, so syncing is stopped.${reason} Contact Acczite support if this is unexpected.` }
      case 'device_limit':
        return {
          tone: 'danger',
          title: 'Computer limit reached',
          action: 'Open Subscription',
          text: license.reason ?? 'Your licence is already in use on the maximum number of computers, so this computer cannot sync. Release one, or contact Acczite support.'
        }
      case 'unverified':
        return {
          tone: 'danger',
          title: 'Licence not verified',
          action: 'Check again',
          text: `${license.reason ?? 'Your licence could not be verified.'} New syncs are stopped until the licence is verified; press Check again when you are online.`
        }
      default:
        return { tone: 'danger', title: 'Syncing stopped', action: 'Open Subscription', text: `Your licence does not allow syncing right now.${reason}` }
    }
  }

  switch (license.status) {
    case 'active':
      return null
    case 'expiring': {
      const when = daysLeftText(license)
      const date = license.expiresAt ? ` on ${fmt.date(license.expiresAt)}` : ''
      return { tone: 'warn', title: 'Licence expiring', action: 'Renew', text: `Your licence expires${date}${when ? ` (${when})` : ''}. Renew before then to keep syncing without a break.` }
    }
    case 'unverified':
      // Before the engine's first check there is nothing to report yet.
      if (license.lastCheckAt === null) return null
      return {
        tone: 'warn',
        title: 'Licence not verified',
        action: 'Check again',
        text: `${license.reason ?? 'Your licence could not be checked with the Acczite server.'} ${
          license.graceEndsAt
            ? `Syncing continues until ${fmt.dateTime(license.graceEndsAt)}; connect to the internet before then.`
            : 'Syncing continues for now.'
        }`
      }
    default:
      return { tone: 'warn', title: 'Licence needs attention', action: 'Open Subscription', text: `Your licence needs attention.${reason}` }
  }
}
