import { useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { RefreshCw } from 'lucide-react'
import { rpc } from '../lib/api'
import { fmt } from '../lib/format'
import { useSession } from '../lib/session'
import { useAsync } from '../lib/useAsync'
import { Badge, Button, Empty, LoadError, Loading, Notice } from '../components/ui'

// Models/History/UnifiedActivityLog.cs (plus the BaseEntity columns).
interface UnifiedActivityLog {
  id: string
  organizationId: string
  sourceSystem: string | null
  entityType: string | null
  entityId: string | null
  eventType: string | null
  description: string | null
  timestamp: string
  userId: string | null
  severity: string | null
  correlationId: string | null
  metadataJson: string | null
}

// Same choices as the two WPF filter boxes.
const SOURCES = ['All Sources', 'Tally', 'MERN', 'WPF'] as const
const TYPES = ['All Events', 'Voucher', 'Stock', 'Employee', 'Attendance'] as const

const LIMIT = 100

const severityColor: Record<string, string> = {
  info: '#10b981',
  warning: '#f59e0b',
  critical: '#ef4444'
}

function clock(value: string): string {
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) return '—'
  return d.toLocaleTimeString('en-IN', { hour: '2-digit', minute: '2-digit', hour12: false })
}

function dayMonth(value: string): string {
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) return ''
  return d.toLocaleDateString('en-IN', { day: '2-digit', month: 'short' })
}

export default function TimelinePage() {
  const navigate = useNavigate()
  const { session } = useSession()
  const configured = session?.hasDatabaseConfig === true
  const [source, setSource] = useState<(typeof SOURCES)[number]>('All Sources')
  const [type, setType] = useState<(typeof TYPES)[number]>('All Events')

  const timeline = useAsync<UnifiedActivityLog[]>(async () => {
    if (!configured) return []
    return (await rpc<UnifiedActivityLog[] | null>('TimelineService', 'GetRecentActivitiesAsync', { limit: LIMIT })) ?? []
  }, [configured])

  const all = useMemo(() => timeline.data ?? [], [timeline.data])

  const visible = useMemo(() => {
    const wantedSource = source === 'All Sources' ? null : source.toLowerCase()
    // "Stock" also matches the "StockItem" entity type written by the engine.
    const wantedType = type === 'All Events' ? null : type.toLowerCase()
    return all.filter(
      (a) =>
        (!wantedSource || (a.sourceSystem ?? '').toLowerCase() === wantedSource) &&
        (!wantedType || (a.entityType ?? '').toLowerCase().startsWith(wantedType))
    )
  }, [all, source, type])

  return (
    <div className="page">
      <p className="muted">A chronological audit trail of all cross-platform activities (Tally, Cloud, and Local).</p>

      <div className="row wrap">
        <Button busy={timeline.loading} disabled={!configured} onClick={timeline.reload}>
          {!timeline.loading && <RefreshCw />}
          Refresh Timeline
        </Button>
        <select className="select" style={{ width: 160 }} aria-label="Source" value={source} onChange={(e) => setSource(e.target.value as (typeof SOURCES)[number])}>
          {SOURCES.map((s) => <option key={s}>{s}</option>)}
        </select>
        <select className="select" style={{ width: 160 }} aria-label="Event type" value={type} onChange={(e) => setType(e.target.value as (typeof TYPES)[number])}>
          {TYPES.map((t) => <option key={t}>{t}</option>)}
        </select>
        {timeline.data && !timeline.error && configured && (
          <span className="muted small">
            {visible.length === all.length ? fmt.int(all.length) : `${fmt.int(visible.length)} of ${fmt.int(all.length)}`}
            {' '}activities (the latest {LIMIT} are loaded)
          </span>
        )}
      </div>

      {!configured ? (
        <Notice tone="warn" action={<Button size="small" onClick={() => navigate('/database')}>Database settings</Button>}>
          No database is configured yet, so there is no activity to show.
        </Notice>
      ) : timeline.error ? (
        <LoadError message={`Could not load timeline: ${timeline.error}`} onRetry={timeline.reload} />
      ) : timeline.loading && !timeline.data ? (
        <Loading label="Loading timeline…" />
      ) : all.length === 0 ? (
        <Empty title="The timeline is currently quiet.">Activities will appear here as they happen across platforms.</Empty>
      ) : visible.length === 0 ? (
        <Empty title="No activities match these filters.">Choose a different source or event type.</Empty>
      ) : (
        <div>
          {visible.map((a, index) => {
            const bar = severityColor[(a.severity ?? '').toLowerCase()] ?? 'transparent'
            const last = index === visible.length - 1
            return (
              <div key={a.id} style={{ display: 'grid', gridTemplateColumns: '72px 24px minmax(0, 1fr)', columnGap: 8 }}>
                <div style={{ textAlign: 'right', paddingTop: 4 }}>
                  <div style={{ fontWeight: 600 }} title={fmt.dateTime(a.timestamp)}>{clock(a.timestamp)}</div>
                  <div className="muted" style={{ fontSize: 11 }}>{dayMonth(a.timestamp)}</div>
                </div>

                <div style={{ position: 'relative' }} aria-hidden="true">
                  {!last && (
                    <span style={{ position: 'absolute', left: 11, top: 12, bottom: -6, width: 2, background: 'var(--border-strong)' }} />
                  )}
                  <span style={{ position: 'absolute', left: 6, top: 6, width: 12, height: 12, borderRadius: '50%', background: 'var(--teal)' }} />
                </div>

                <div className="card" style={{ marginBottom: 16, padding: '14px 16px', borderLeft: `4px solid ${bar}` }}>
                  <div className="row" style={{ gap: 8, marginBottom: 6 }}>
                    {a.sourceSystem && <Badge tone="info">{a.sourceSystem}</Badge>}
                    <strong>{a.eventType}</strong>
                    {a.severity && a.severity.toLowerCase() !== 'info' && (
                      <Badge tone={a.severity.toLowerCase() === 'critical' ? 'danger' : 'warn'}>{a.severity}</Badge>
                    )}
                  </div>
                  <div style={{ wordBreak: 'break-word' }}>{a.description}</div>
                  {(a.entityType || a.correlationId) && (
                    <div className="row wrap muted" style={{ marginTop: 8, fontSize: 11 }}>
                      {a.entityType && <span>{a.entityType}</span>}
                      {a.correlationId && <span className="mono" style={{ fontSize: 11 }}>Workflow: {a.correlationId}</span>}
                    </div>
                  )}
                </div>
              </div>
            )
          })}
        </div>
      )}
    </div>
  )
}
