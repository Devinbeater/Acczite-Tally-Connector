import { useNavigate } from 'react-router-dom'
import { AlertTriangle, ArrowLeft, RefreshCw, Search } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { fmt, toInputDate } from '../lib/format'
import { Badge, Button, Card, Empty, Loading, LoadError } from '../components/ui'

// AnomalyRecord (Models/Analytics/ReportingModels.cs), from FinancialAnalysisService.GetAnomaliesAsync.
interface AnomalyRecord {
  title: string | null
  description: string | null
  severity: string | null // Low, Medium, High
  detectedAt: string
  relatedVoucherId: string | null
  relatedEntityName: string | null
}

const GUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

function severityLook(severity: string | null): { background: string; color: string; tone: 'danger' | 'warn' | undefined } {
  if (severity === 'Medium') return { background: 'var(--warn-soft)', color: 'var(--warn)', tone: 'warn' }
  if (severity === 'Low') return { background: 'var(--surface-2)', color: 'var(--muted)', tone: undefined }
  return { background: 'var(--danger-soft)', color: 'var(--danger)', tone: 'danger' }
}

export default function AnomalyDetectionPage() {
  const navigate = useNavigate()
  const { session } = useSession()
  const anomalies = useAsync(() => rpc<AnomalyRecord[]>('FinancialAnalysisService', 'GetAnomaliesAsync'), [])

  // The service compares this month's debit total of each ledger with the other months of the
  // current calendar year, so that is the period worth opening in the ledger.
  const investigate = (record: AnomalyRecord): void => {
    if (!record.relatedEntityName) return
    const today = new Date()
    const query = new URLSearchParams({
      ledgerName: record.relatedEntityName,
      from: `${today.getFullYear()}-01-01`,
      to: toInputDate(today)
    })
    navigate(`/ledger-drilldown?${query.toString()}`)
  }

  const list = anomalies.data ?? []

  return (
    <div className="page">
      <div className="row wrap">
        <Button variant="ghost" onClick={() => navigate(-1)}>
          <ArrowLeft />
          Back
        </Button>
        <div className="grow">
          <h2>Smart Audit &amp; Anomaly Detection</h2>
          <p className="muted small">Flags ledgers whose debit total this month is more than twice their monthly average for the year.</p>
        </div>
        <Button busy={anomalies.loading} onClick={anomalies.reload}>
          {!anomalies.loading && <RefreshCw />}
          Scan again
        </Button>
      </div>

      {anomalies.error ? (
        <LoadError message={`Failed to scan for anomalies: ${anomalies.error}`} onRetry={anomalies.reload} />
      ) : !anomalies.data ? (
        <Loading label="Scanning for anomalies…" />
      ) : list.length === 0 ? (
        <Card>
          <Empty title="No anomalies found">
            {!session?.hasDatabaseConfig
              ? 'No database is configured yet. Set one up in Settings, then run a sync.'
              : 'No ledger shows an unusual spike this month. The scan uses the monthly ledger snapshots built during a sync.'}
          </Empty>
        </Card>
      ) : (
        <div className="stack" style={{ gap: 14, opacity: anomalies.loading ? 0.6 : 1 }}>
          {list.map((record, index) => {
            const look = severityLook(record.severity)
            const canOpen = !!record.relatedEntityName && !GUID.test(record.relatedEntityName)
            return (
              <Card key={`${record.relatedEntityName ?? ''}-${index}`}>
                <div className="row" style={{ alignItems: 'flex-start', gap: 18 }}>
                  <div style={{ display: 'grid', placeItems: 'center', width: 52, height: 52, borderRadius: '50%', background: look.background, color: look.color, flex: 'none' }}>
                    <AlertTriangle style={{ width: 24, height: 24 }} />
                  </div>
                  <div className="grow stack" style={{ gap: 4 }}>
                    <div className="row wrap">
                      <h2>{record.title ?? 'Anomaly'}</h2>
                      {record.severity && <Badge tone={look.tone}>{record.severity}</Badge>}
                      <span className="grow" />
                      <span className="muted small">{fmt.dateTime(record.detectedAt)}</span>
                    </div>
                    {record.relatedEntityName && <strong style={{ color: 'var(--teal)' }}>{record.relatedEntityName}</strong>}
                    <p style={{ opacity: 0.85 }}>{record.description}</p>
                    {canOpen && (
                      <div style={{ marginTop: 10 }}>
                        <Button variant="primary" onClick={() => investigate(record)}>
                          <Search />
                          Investigate in ledger
                        </Button>
                      </div>
                    )}
                  </div>
                </div>
              </Card>
            )
          })}
        </div>
      )}
    </div>
  )
}
