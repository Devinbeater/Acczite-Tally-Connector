import { RefreshCw } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { fmt } from '../lib/format'
import { Badge, Button, Card, Empty, Loading, LoadError, Stat } from '../components/ui'

// CustomerRiskProfile (Models/Analytics/CustomerRisk.cs), from CustomerRiskService.GetHighRiskCustomersAsync.
interface RiskIndicator {
  type: string | null // Aging, Volume, PaymentDelay
  status: string | null // Good, Warning, Bad
  message: string | null
}

interface CustomerRiskProfile {
  ledgerId: string
  customerName: string | null
  totalOutstanding: number
  overdueAmount: number
  averagePaymentDays: number
  riskLevel: string | null // Low, Medium, High, Critical
  riskReason: string | null
  indicators: RiskIndicator[]
}

function levelTone(level: string | null): 'danger' | 'warn' | 'ok' {
  if (level === 'Critical') return 'danger'
  if (level === 'High') return 'warn'
  return 'ok'
}

function indicatorTone(status: string | null): 'danger' | 'warn' | 'ok' | undefined {
  if (status === 'Bad') return 'danger'
  if (status === 'Warning') return 'warn'
  if (status === 'Good') return 'ok'
  return undefined
}

export default function RiskMonitorPage() {
  const { session } = useSession()
  const risks = useAsync(() => rpc<CustomerRiskProfile[]>('CustomerRiskService', 'GetHighRiskCustomersAsync'), [])

  const list = risks.data ?? []
  const highRiskCount = list.filter((r) => r.riskLevel === 'High' || r.riskLevel === 'Critical').length
  const totalExposure = list.reduce((sum, r) => sum + r.totalOutstanding, 0)

  return (
    <div className="page">
      <div className="row wrap">
        <div className="grow">
          <h2>Customer Risk Monitor</h2>
          <p className="muted small">Sundry Debtors whose latest outstanding balance is above ₹5,00,000 (High) or ₹10,00,000 (Critical).</p>
        </div>
        <Button busy={risks.loading} onClick={risks.reload}>
          {!risks.loading && <RefreshCw />}
          Refresh
        </Button>
      </div>

      {risks.error ? (
        <LoadError message={`Failed to load risk analysis: ${risks.error}`} onRetry={risks.reload} />
      ) : !risks.data ? (
        <Loading label="Analysing customer balances…" />
      ) : (
        <div className="stack" style={{ gap: 16, opacity: risks.loading ? 0.6 : 1 }}>
          <div className="grid cols-2">
            <Stat label="High Risk Debtors" value={fmt.int(highRiskCount)} tone={highRiskCount > 0 ? 'danger' : undefined} />
            <Stat label="Total Risk Exposure" value={fmt.money(totalExposure)} />
          </div>

          <Card title="Delinquency Watchlist" flush>
            {list.length === 0 ? (
              <Empty title="No high-risk customers">
                {!session?.hasDatabaseConfig
                  ? 'No database is configured yet. Set one up in Settings, then run a sync.'
                  : 'No Sundry Debtors ledger has an outstanding balance above ₹5,00,000 in the latest ledger snapshots.'}
              </Empty>
            ) : (
              <div className="table-wrap" style={{ marginTop: 12 }}>
                <table className="table">
                  <thead>
                    <tr>
                      <th>Customer</th>
                      <th className="num" style={{ width: 200 }}>Outstanding</th>
                      <th style={{ width: 220 }}>Indicators</th>
                      <th style={{ width: 110 }}>Risk</th>
                    </tr>
                  </thead>
                  <tbody>
                    {list.map((profile) => (
                      <tr key={profile.ledgerId}>
                        <td>
                          <div style={{ fontWeight: 600, fontSize: 15 }}>{profile.customerName ?? 'Unknown'}</div>
                          {profile.riskReason && <div className="muted small">{profile.riskReason}</div>}
                        </td>
                        <td className="num" style={{ fontWeight: 600, fontSize: 15 }}>{fmt.money(profile.totalOutstanding)}</td>
                        <td>
                          <div className="row wrap" style={{ gap: 6 }}>
                            {profile.indicators.map((indicator, index) => (
                              <span key={index} title={indicator.message ?? undefined}>
                                <Badge tone={indicatorTone(indicator.status)}>{indicator.type}</Badge>
                              </span>
                            ))}
                          </div>
                          {profile.indicators.map((indicator, index) =>
                            indicator.message ? <div key={index} className="muted small" style={{ marginTop: 4 }}>{indicator.message}</div> : null
                          )}
                        </td>
                        <td><Badge tone={levelTone(profile.riskLevel)}>{profile.riskLevel ?? '—'}</Badge></td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </Card>
        </div>
      )}
    </div>
  )
}
