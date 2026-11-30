import { Suspense, useCallback, useEffect, useRef, useState } from 'react'
import { Navigate, NavLink, Route, Routes, useLocation, useNavigate } from 'react-router-dom'
import { CircleHelp, LogOut, Search, TriangleAlert } from 'lucide-react'
import logo from '../logo.jpg'
import { navGroups, routeFor, routes, type RouteDef } from '../routes'
import { useSession } from '../lib/session'
import { useSync } from '../lib/sync'
import { api, errorMessage } from '../lib/api'
import { fmt } from '../lib/format'
import { prefs } from '../lib/prefs'
import { describeLicence, useLicense } from '../lib/license'
import { GuideProvider, useGuide, type TourStep } from './Tour'
import { Button, Empty, Loading, Progress, useDialogs } from './ui'

/** The guided tour. A step is left out when its menu entry is not shown for the user's role. */
const TOUR: TourStep[] = [
  { title: 'Welcome to Acczite', body: 'This short tour shows where things are. It takes under a minute, and you can replay it any time from the ? button at the top.' },
  { target: 'nav:/setup', title: 'Setup Guide', body: 'Four steps: connect your database, connect Tally, choose the data, run the first sync. Come back here whenever a connection changes.' },
  { target: 'nav:/sync', title: 'Sync Tally Data', body: 'Bring Tally data into your database. One button syncs everything; or tick only the collections you want.' },
  { target: 'sync-badge', title: 'Live sync status', body: 'Shows whether a sync is running and how many records are in. Click it to see progress, pause or cancel.' },
  { target: 'nav:/dashboard', title: 'Sync Status', body: 'A summary of what has been synced, when, and anything that needs attention.' },
  { target: 'nav:/vouchers', title: 'Explore your books', body: 'Vouchers, daybook, ledgers, trial balance, profit and loss, balance sheet, stock and GST, all read from the synced data.' },
  { target: 'search', title: 'Search everything', body: 'Find a voucher, ledger or stock item by name or number from any screen.' },
  { target: 'nav:/settings', title: 'Settings', body: 'Tally connection and database details. Use this when Tally runs on another computer or in the cloud.' },
  { target: 'nav:/subscription', title: 'Subscription', body: 'Your licence, when it expires, and how to renew it. You are warned here and at the top of the window before it runs out.' },
  { target: 'help', title: 'Replay this tour', body: 'Click the ? button whenever you want to see this tour again.' }
]

export function Shell() {
  const finished = useCallback(() => prefs.set('tour.seen', '1'), [])
  return (
    <GuideProvider steps={TOUR} onFinished={finished}>
      <ShellFrame />
    </GuideProvider>
  )
}

function ShellFrame() {
  const { startTour } = useGuide()
  const { license, loading: licenceLoading, refresh: refreshLicence } = useLicense()
  const { session, role, logout, refresh } = useSession()
  const { state } = useSync()
  const dialogs = useDialogs()
  const navigate = useNavigate()
  const location = useLocation()

  const allowed = (route: RouteDef): boolean => route.roles.includes(role)
  const current = routeFor(location.pathname)

  // When the engine stops allowing syncs, the user lands on the Subscription screen once,
  // as in the WPF app. Only on a change into "blocked", not on every update while blocked.
  const message = describeLicence(license)
  const blocked = license !== null && !license.syncAllowed
  const wasBlocked = useRef(false)
  useEffect(() => {
    // On the Subscription screen itself the page already says it (and Check again has its own dialog).
    if (blocked && !wasBlocked.current && message && location.pathname !== '/subscription') {
      navigate('/subscription', { replace: true })
      void dialogs.alert(message.title, message.text, 'danger')
    }
    wasBlocked.current = blocked
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [blocked])

  // First run: an admin with nothing connected starts in the setup guide; everyone else gets the tour once.
  const greeted = useRef(false)
  const tourTimer = useRef<number | null>(null)
  useEffect(() => {
    // Wait for the licence decision: a blocked account goes to Subscription, not the setup guide.
    if (greeted.current || !session || licenceLoading || blocked) return
    greeted.current = true
    const needsSetup = role === 'admin' && (!session.hasDatabaseConfig || !session.hasTallyConfig)
    if (needsSetup && prefs.get('setup.done') !== '1') {
      navigate('/setup', { replace: true })
      return
    }
    if (prefs.get('tour.seen') !== '1') {
      // Wait for the first screen to render so the tour has something to point at.
      // The session object is replaced soon after login (licence check), which re-runs this
      // effect; the timer must survive that, so it is only cleared when the shell goes away.
      tourTimer.current = window.setTimeout(startTour, 600)
    }
  }, [session, role, navigate, startTour, licenceLoading, blocked])

  useEffect(() => () => {
    if (tourTimer.current !== null) window.clearTimeout(tourTimer.current)
  }, [])

  // The sync screen needs a database and a Tally connection; the setup guide walks through both.
  const openSyncHub = async (): Promise<void> => {
    try {
      const fresh = await refresh()
      if (!fresh.hasDatabaseConfig || (!fresh.hasTallyConfig && !fresh.isTallyConnected)) {
        navigate('/setup')
        return
      }
      navigate('/sync')
    } catch (e) {
      await dialogs.alert('Navigation failed', errorMessage(e), 'danger')
    }
  }

  const signOut = async (): Promise<void> => {
    if (state?.isSyncing) {
      const ok = await dialogs.confirm('Sync in progress', 'A synchronization is running. Logging out will cancel it. Continue?', { yes: 'Log out', no: 'Stay' })
      if (!ok) return
      await api.post('/sync/cancel').catch(() => undefined)
    }
    await logout().catch(async (e: unknown) => dialogs.alert('Logout failed', errorMessage(e), 'danger'))
  }

  // Shown on every screen whenever the licence is anything but active; wording from describeLicence.
  const banner = message
  const [checkingLicence, setCheckingLicence] = useState(false)
  const bannerAction = async (): Promise<void> => {
    if (banner?.action !== 'Check again') {
      navigate('/subscription')
      return
    }
    setCheckingLicence(true)
    const next = await refreshLicence()
    setCheckingLicence(false)
    if (next?.lastCheckSucceeded === false) {
      await dialogs.alert('Acczite server not reached', 'The licence could not be checked just now. Check the internet connection and try again.', 'warn')
    }
  }

  const initials = (session?.username ?? '?').split(/[\s@._-]+/).filter(Boolean).slice(0, 2).map((p) => p[0]?.toUpperCase()).join('') || '?'

  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <img src={logo} alt="" />
          <span>ACCZITE</span>
        </div>
        <nav className="nav" aria-label="Main">
          {navGroups.map((group) => {
            const items = routes.filter((r) => r.nav?.group === group && allowed(r))
            if (items.length === 0) return null
            return (
              <div key={group}>
                {group !== 'top' && group !== 'bottom' && <div className="nav-group">{group}</div>}
                {group === 'bottom' && <div style={{ height: 16 }} />}
                {items.map((route) => {
                  const Icon = route.nav!.icon
                  if (route.path === '/sync') {
                    const active = location.pathname.startsWith('/sync') && location.pathname !== '/sync-monitor'
                    return (
                      <button key={route.path} type="button" data-tour={`nav:${route.path}`} className={active ? 'nav-item active' : 'nav-item'} onClick={() => void openSyncHub()}>
                        <Icon />
                        {route.nav!.label}
                      </button>
                    )
                  }
                  return (
                    <NavLink key={route.path} to={route.path} end data-tour={`nav:${route.path}`} className={({ isActive }) => (isActive ? 'nav-item active' : 'nav-item')}>
                      <Icon />
                      {route.nav!.label}
                    </NavLink>
                  )
                })}
              </div>
            )
          })}
          <button type="button" className="nav-item danger" style={{ marginTop: 12 }} onClick={() => void signOut()}>
            <LogOut />
            Logout
          </button>
        </nav>
      </aside>

      <div className={banner ? 'main with-banner' : 'main'}>
        <header className="header">
          <h1>{current?.title ?? 'Acczite'}</h1>
          <button type="button" className="icon-btn" data-tour="search" title="Search everything" aria-label="Search everything" onClick={() => navigate('/search')}>
            <Search />
          </button>
          <button type="button" className="icon-btn" data-tour="help" title="Show the guided tour" aria-label="Show the guided tour" onClick={startTour}>
            <CircleHelp />
          </button>
          <div className="header-org" title={session?.organizationName ?? undefined}>
            {session?.organizationName ?? 'Current Organization'}
          </div>
          <SyncBadge onClick={() => navigate(role === 'admin' ? '/sync/run' : '/dashboard')} />
          <div className="avatar" title={session?.username ?? undefined}>{initials}</div>
        </header>

        {banner && (
          <div className={`banner ${banner.tone}`} role={banner.tone === 'danger' ? 'alert' : 'status'}>
            <TriangleAlert />
            <span className="grow">{banner.text}</span>
            {(location.pathname !== '/subscription' || banner.action === 'Check again') && (
              <Button size="small" busy={checkingLicence} onClick={() => void bannerAction()}>{banner.action}</Button>
            )}
          </div>
        )}

        <main className="content">
          <Suspense fallback={<Loading full />}>
            <Routes>
              <Route path="/" element={<Navigate to="/dashboard" replace />} />
              {routes.filter(allowed).map((route) => (
                <Route key={route.path} path={route.path} element={<route.component />} />
              ))}
              <Route path="*" element={<Empty title="This screen is not available">Your role does not include it, or it does not exist.</Empty>} />
            </Routes>
          </Suspense>
        </main>
      </div>
    </div>
  )
}

function SyncBadge({ onClick }: { onClick: () => void }) {
  const { state } = useSync()

  let tone = 'idle'
  let text = 'Synced'
  if (state?.isSyncing) {
    tone = 'running'
    text = `${state.currentStage} - ${fmt.int(state.totalRecordsSynced)}`
  } else if (state?.currentStage === 'Sync complete') {
    text = `${fmt.int(state.totalRecordsSynced)} records synced`
  } else if (state?.currentStage === 'Sync failed') {
    tone = 'failed'
    text = 'Sync failed'
  } else if (state?.currentStage === 'Sync cancelled') {
    tone = 'cancelled'
    text = 'Sync cancelled'
  }

  return (
    <button type="button" data-tour="sync-badge" className={`sync-badge ${tone}`} onClick={onClick} title="Open sync status">
      <span className="row">
        <span className="dot" />
        <span style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{text}</span>
      </span>
      {state?.isSyncing && (
        <div style={{ marginTop: 6 }}>
          <Progress thin value={state.progressPercent} indeterminate={state.isProgressIndeterminate} />
        </div>
      )}
    </button>
  )
}
