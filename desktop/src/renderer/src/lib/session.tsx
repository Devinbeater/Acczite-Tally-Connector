import { createContext, useCallback, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'
import { api } from './api'

export interface Session {
  isAuthenticated: boolean
  username: string | null
  authority: string | null
  isTrialExpired: boolean
  organizationId: string | null
  organizationName: string | null
  permissions: { sectionKey: string; actions: string[] }[]
  apiBaseUrl: string
  hasDatabaseConfig: boolean
  hasTallyConfig: boolean
  databaseType: string | null
  isDatabaseConnected: boolean
  isTallyConnected: boolean
  tallyCompanyName: string | null
  syncDirection: number
}

export type Role = 'admin' | 'accountant' | 'viewer'

interface SessionContextValue {
  session: Session | null
  /** True until the first restore attempt has finished. */
  restoring: boolean
  role: Role
  login: (identifier: string, password: string) => Promise<void>
  logout: () => Promise<void>
  refresh: () => Promise<Session>
}

const SessionContext = createContext<SessionContextValue | null>(null)

export function roleOf(authority: string | null | undefined): Role {
  const value = (authority ?? 'viewer').toLowerCase()
  if (value === 'admin' || value === 'superadmin') return 'admin'
  if (value === 'accountant') return 'accountant'
  return 'viewer'
}

export function SessionProvider({ children }: { children: ReactNode }) {
  const [session, setSession] = useState<Session | null>(null)
  const [restoring, setRestoring] = useState(true)

  useEffect(() => {
    let cancelled = false
    api
      .post<Session>('/session/restore')
      .then((s) => {
        if (!cancelled) setSession(s)
      })
      .catch(() => {
        // A failed restore simply lands on the login screen.
      })
      .finally(() => {
        if (!cancelled) setRestoring(false)
      })
    return () => {
      cancelled = true
    }
  }, [])

  const login = useCallback(async (identifier: string, password: string) => {
    setSession(await api.post<Session>('/session/login', { identifier, password }))
  }, [])

  const logout = useCallback(async () => {
    setSession(await api.post<Session>('/session/logout'))
  }, [])

  const refresh = useCallback(async () => {
    const next = await api.get<Session>('/session')
    setSession(next)
    return next
  }, [])

  const value = useMemo<SessionContextValue>(
    () => ({ session, restoring, role: roleOf(session?.authority), login, logout, refresh }),
    [session, restoring, login, logout, refresh]
  )

  return <SessionContext.Provider value={value}>{children}</SessionContext.Provider>
}

export function useSession(): SessionContextValue {
  const value = useContext(SessionContext)
  if (!value) throw new Error('useSession must be used inside SessionProvider')
  return value
}
