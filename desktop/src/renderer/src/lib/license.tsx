import { createContext, useCallback, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'
import { api, errorMessage } from './api'
import { useSession } from './session'

export interface LicensePackage {
  code: string
  name: string
  description: string | null
  price: number | null
  months: number | null
  payUrl: string | null
}

export interface License {
  /** "server": dates and packages came from the Acczite server. "account": only the expired flag is known. */
  source: 'server' | 'account'
  status: 'active' | 'expiring' | 'expired'
  planName: string | null
  expiresAt: string | null
  daysLeft: number | null
  renewUrl: string
  packages: LicensePackage[]
}

interface LicenseContextValue {
  license: License | null
  loading: boolean
  error: string | null
  /** Asks the server again, e.g. after paying in the browser. */
  reload: () => Promise<License | null>
}

const LicenseContext = createContext<LicenseContextValue | null>(null)

/** Re-check twice a day so an app left open notices an expiry or a renewal. */
const RECHECK_MS = 12 * 60 * 60 * 1000

export function LicenseProvider({ children }: { children: ReactNode }) {
  const { refresh } = useSession()
  const [license, setLicense] = useState<License | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)

  const reload = useCallback(async (): Promise<License | null> => {
    setLoading(true)
    try {
      const next = await api.get<License>('/license')
      setLicense(next)
      setError(null)
      // The engine updates the session's expired flag from the same answer.
      await refresh().catch(() => undefined)
      return next
    } catch (e) {
      setError(errorMessage(e))
      return null
    } finally {
      setLoading(false)
    }
  }, [refresh])

  useEffect(() => {
    void reload()
    const timer = window.setInterval(() => void reload(), RECHECK_MS)
    return () => window.clearInterval(timer)
  }, [reload])

  const value = useMemo(() => ({ license, loading, error, reload }), [license, loading, error, reload])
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
