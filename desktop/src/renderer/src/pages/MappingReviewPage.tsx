import { useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { ArrowRight, Check, Link2, Package, RefreshCw, User, Warehouse, X } from 'lucide-react'
import { errorMessage, rpc } from '../lib/api'
import { fmt } from '../lib/format'
import { useSession } from '../lib/session'
import { useAsync } from '../lib/useAsync'
import { Badge, Button, Card, Empty, LoadError, Loading, Notice, useDialogs } from '../components/ui'

// Models/Integration/IntegrationCoreModels.cs (plus the BaseEntity columns).
interface PendingMapping {
  id: string
  organizationId: string
  entityType: string | null
  mernId: string | null
  mernDisplayName: string | null
  suggestedTallyGuid: string | null
  suggestedTallyName: string | null
  /** 0.0 to 1.0 */
  confidenceScore: number
  status: string | null
  createdAt: string
}

// Same choices as the WPF filter box.
const TYPES = ['All Types', 'Product', 'Employee', 'Godown'] as const

function EntityIcon({ type }: { type: string | null }) {
  const Icon = type === 'Product' ? Package : type === 'Employee' ? User : type === 'Godown' ? Warehouse : Link2
  return <Icon aria-hidden="true" style={{ width: 22, height: 22, color: 'var(--muted)', flex: 'none' }} />
}

export default function MappingReviewPage() {
  const navigate = useNavigate()
  const dialogs = useDialogs()
  const { session } = useSession()
  const configured = session?.hasDatabaseConfig === true
  const [type, setType] = useState<(typeof TYPES)[number]>('All Types')
  const [busy, setBusy] = useState<{ id: string; action: 'approve' | 'reject' } | null>(null)

  const pending = useAsync<PendingMapping[]>(async () => {
    if (!configured) return []
    return (await rpc<PendingMapping[] | null>('EntityMappingService', 'GetPendingMappingsAsync')) ?? []
  }, [configured])

  const all = useMemo(() => pending.data ?? [], [pending.data])
  const visible = useMemo(() => (type === 'All Types' ? all : all.filter((m) => m.entityType === type)), [all, type])

  const act = async (mapping: PendingMapping, action: 'approve' | 'reject'): Promise<void> => {
    if (busy) return
    setBusy({ id: mapping.id, action })
    try {
      await rpc<null>('EntityMappingService', action === 'approve' ? 'ApproveMappingAsync' : 'RejectMappingAsync', {
        mappingId: mapping.id
      })
      pending.reload()
    } catch (e) {
      await dialogs.alert(
        'Mapping Error',
        `${action === 'approve' ? 'Approval' : 'Rejection'} failed: ${errorMessage(e)}`,
        'danger'
      )
    } finally {
      setBusy(null)
    }
  }

  return (
    <div className="page">
      <p className="muted">Review and confirm suggested links between MERN cloud entities and Tally records.</p>

      <div className="row wrap">
        <Button busy={pending.loading} disabled={!configured} onClick={pending.reload}>
          {!pending.loading && <RefreshCw />}
          Refresh List
        </Button>
        <select className="select" style={{ width: 180 }} aria-label="Filter by type" value={type} onChange={(e) => setType(e.target.value as (typeof TYPES)[number])}>
          {TYPES.map((t) => <option key={t}>{t}</option>)}
        </select>
        {pending.data && !pending.error && configured && (
          <span className="muted small">
            {visible.length === all.length ? fmt.int(all.length) : `${fmt.int(visible.length)} of ${fmt.int(all.length)}`} pending
          </span>
        )}
      </div>

      {!configured ? (
        <Notice tone="warn" action={<Button size="small" onClick={() => navigate('/database')}>Database settings</Button>}>
          No database is configured yet, so there are no mappings to review.
        </Notice>
      ) : pending.error ? (
        <LoadError message={`Error loading mappings: ${pending.error}`} onRetry={pending.reload} />
      ) : pending.loading && !pending.data ? (
        <Loading label="Loading pending mappings…" />
      ) : all.length === 0 ? (
        <Empty title="No pending mappings found.">All cloud entities have been successfully linked to Tally records.</Empty>
      ) : visible.length === 0 ? (
        <Empty title={`No pending ${type} mappings.`}>Choose a different type to see the others.</Empty>
      ) : (
        <Card flush>
          <div className="table-wrap">
            <table className="table">
              <thead>
                <tr>
                  <th style={{ width: 44 }} />
                  <th>Cloud (MERN) entity</th>
                  <th style={{ width: 36 }} />
                  <th>Suggested Tally match</th>
                  <th style={{ width: 110 }}>Status</th>
                  <th style={{ width: 230 }} />
                </tr>
              </thead>
              <tbody>
                {visible.map((m) => {
                  const rowBusy = busy?.id === m.id
                  return (
                    <tr key={m.id}>
                      <td style={{ verticalAlign: 'middle' }}><EntityIcon type={m.entityType} /></td>
                      <td>
                        <div style={{ fontWeight: 600, fontSize: 15 }}>{m.mernDisplayName}</div>
                        <div className="muted small">{m.entityType}</div>
                        <div className="muted mono" style={{ fontSize: 11 }}>MERN ID: {m.mernId}</div>
                      </td>
                      <td style={{ verticalAlign: 'middle' }}>
                        <ArrowRight aria-hidden="true" style={{ width: 18, height: 18, color: 'var(--muted)' }} />
                      </td>
                      <td>
                        <div style={{ fontWeight: 600, fontSize: 15, color: 'var(--teal)' }}>{m.suggestedTallyName}</div>
                        <div className="muted small">Tally Suggested Match</div>
                        <div style={{ fontSize: 12, color: 'var(--ok)' }}>Confidence: {fmt.percent(m.confidenceScore * 100, 0)}</div>
                      </td>
                      <td style={{ verticalAlign: 'middle' }}><Badge tone="warn">{m.status}</Badge></td>
                      <td style={{ verticalAlign: 'middle' }}>
                        <div className="row end" style={{ gap: 8 }}>
                          <Button
                            size="small"
                            style={{ color: 'var(--ok)', borderColor: '#b5e6c6' }}
                            busy={rowBusy && busy?.action === 'approve'}
                            disabled={busy !== null || pending.loading}
                            onClick={() => void act(m, 'approve')}
                          >
                            {!(rowBusy && busy?.action === 'approve') && <Check />}
                            Approve
                          </Button>
                          <Button
                            size="small"
                            variant="danger"
                            busy={rowBusy && busy?.action === 'reject'}
                            disabled={busy !== null || pending.loading}
                            onClick={() => void act(m, 'reject')}
                          >
                            {!(rowBusy && busy?.action === 'reject') && <X />}
                            Reject
                          </Button>
                        </div>
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          </div>
        </Card>
      )}
    </div>
  )
}
