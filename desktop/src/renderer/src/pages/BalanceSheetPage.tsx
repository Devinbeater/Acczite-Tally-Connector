import { useState } from 'react'
import { ChevronRight, RefreshCw } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { financialYearStart, fmt, toInputDate } from '../lib/format'
import { Button, Card, Empty, Field, Loading, LoadError } from '../components/ui'

// BalanceSheetService.GetBalanceSheetAsync (Services/Reports/BalanceSheetService.cs)
interface BSLedger {
  ledgerName: string
  amount: number
}

interface BSGroup {
  groupName: string
  totalAmount: number
  ledgers: BSLedger[]
}

interface BalanceSheetReport {
  assets: BSGroup[]
  liabilities: BSGroup[]
  totalAssets: number
  totalLiabilities: number
  difference: number
  isBalanced: boolean
  asOfDate: string
}

// FinancialHealthService.ComputeAsync (Services/Reports/FinancialHealthService.cs)
type HealthStatus = 'Green' | 'Yellow' | 'Red'

interface FinancialHealth {
  tbStatus: HealthStatus
  tbTotalDebit: number
  tbTotalCredit: number
  tbDifference: number
  bsStatus: HealthStatus
  bsAssets: number
  bsLiabilities: number
  bsDifference: number
  bsDifferenceLabel: string
  netProfit: number
  overallStatus: HealthStatus
  issues: string[]
  generatedAt: string
  diagnostics: { description: string; severity: HealthStatus }[]
  topUnbalancedVouchers: { voucherNumber: string; voucherDate: string; voucherType: string; imbalance: number }[]
  orphanLedgers: { ledgerName: string; parentGroup: string }[]
}

const startOfDay = (day: string): string => `${day}T00:00:00`
const endOfDay = (day: string): string => `${day}T23:59:59.999`

function parseDay(day: string): Date {
  const [y, m, d] = day.split('-').map(Number)
  return new Date(y, m - 1, d)
}

const HEALTH = {
  Green: { label: 'Balanced', background: 'var(--ok-soft)', dot: 'var(--ok)', text: 'var(--ok)' },
  Yellow: { label: 'Unclosed P&L', background: 'var(--warn-soft)', dot: 'var(--warn)', text: '#78350f' },
  Red: { label: 'Data Mismatch', background: 'var(--danger-soft)', dot: 'var(--danger)', text: '#991b1b' }
} as const

function Side({ title, totalLabel, groups, total }: { title: string; totalLabel: string; groups: BSGroup[]; total: number }) {
  return (
    <Card title={title}>
      {groups.length === 0 ? (
        <p className="muted" style={{ padding: '12px 0' }}>No balances on this side.</p>
      ) : (
        <div className="stack" style={{ gap: 4 }}>
          {groups.map((group) => (
            <details key={group.groupName} className="bs-group">
              <summary className="row between" style={{ cursor: 'pointer', padding: '7px 0', fontWeight: 600, listStyle: 'none' }}>
                <span className="row" style={{ gap: 6 }}>
                  <ChevronRight className="bs-chevron" style={{ width: 16, height: 16, flex: 'none' }} />
                  {group.groupName}
                </span>
                <span className="num">{fmt.money(group.totalAmount)}</span>
              </summary>
              {group.ledgers.map((ledger) => (
                <div key={ledger.ledgerName} className="row between muted" style={{ padding: '3px 0 3px 22px', fontSize: 13 }}>
                  <span>{ledger.ledgerName}</span>
                  <span className="num">{fmt.money(ledger.amount)}</span>
                </div>
              ))}
            </details>
          ))}
        </div>
      )}
      <div className="row between" style={{ borderTop: '2px solid var(--border-strong)', marginTop: 14, paddingTop: 12, fontWeight: 700, fontSize: 16 }}>
        <span>{totalLabel}</span>
        <span className="num">{fmt.money(total)}</span>
      </div>
    </Card>
  )
}

function HealthPanel({ health }: { health: FinancialHealth }) {
  // When there are no accounting groups the service returns early with bsStatus left at its
  // default (Green) and only overallStatus = Red; do not report that as "Balanced".
  const notChecked = !health.bsDifferenceLabel && health.overallStatus === 'Red'
  const look = notChecked ? { ...HEALTH.Red, label: 'Not verified' } : (HEALTH[health.bsStatus] ?? HEALTH.Red)
  const hasDiagnostics = health.diagnostics.length > 0 || health.topUnbalancedVouchers.length > 0 || health.orphanLedgers.length > 0

  return (
    <div className="stack">
      <div className="row wrap" style={{ background: look.background, color: look.text, borderRadius: 'var(--radius)', padding: '10px 16px' }}>
        <span className="dot" style={{ background: look.dot, width: 12, height: 12 }} />
        <strong>{look.label}</strong>
        <span className="grow" style={{ opacity: 0.85 }}>{health.bsDifferenceLabel || health.issues[0] || ''}</span>
        {Math.abs(health.bsDifference) >= 0.01 && <strong className="num">Diff: {fmt.money(Math.abs(health.bsDifference))}</strong>}
        <span className="small" style={{ opacity: 0.7 }}>Verified {fmt.dateTime(health.generatedAt)}</span>
      </div>

      {hasDiagnostics && (
        <Card title={<h3 style={{ color: 'var(--danger)' }}>Diagnostics</h3>}>
          <div className="stack">
            {health.diagnostics.map((item, index) => (
              <div key={index} className="row" style={{ alignItems: 'flex-start', gap: 10 }}>
                <span className={item.severity === 'Red' ? 'dot danger' : 'dot warn'} style={{ marginTop: 6 }} />
                <span>{item.description}</span>
              </div>
            ))}

            {health.topUnbalancedVouchers.length > 0 && (
              <div>
                <h3 style={{ margin: '4px 0 8px' }}>Top Unbalanced Vouchers</h3>
                <div className="table-wrap">
                  <table className="table">
                    <thead>
                      <tr><th>Voucher No.</th><th>Date</th><th>Type</th><th className="num">Imbalance</th></tr>
                    </thead>
                    <tbody>
                      {health.topUnbalancedVouchers.map((v, index) => (
                        <tr key={`${v.voucherNumber}-${index}`}>
                          <td>{v.voucherNumber || '—'}</td>
                          <td>{fmt.date(v.voucherDate)}</td>
                          <td>{v.voucherType || '—'}</td>
                          <td className="num" style={{ color: 'var(--danger)', fontWeight: 600 }}>{fmt.drCr(v.imbalance)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}

            {health.orphanLedgers.length > 0 && (
              <div>
                <h3 style={{ margin: '4px 0 8px' }}>Unclassified Ledgers (excluded from reports)</h3>
                <div className="table-wrap">
                  <table className="table">
                    <thead>
                      <tr><th>Ledger</th><th>Parent Group</th></tr>
                    </thead>
                    <tbody>
                      {health.orphanLedgers.map((l, index) => (
                        <tr key={`${l.ledgerName}-${index}`}>
                          <td>{l.ledgerName}</td>
                          <td className="muted">{l.parentGroup}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </div>
        </Card>
      )}
    </div>
  )
}

export default function BalanceSheetPage() {
  const { session } = useSession()
  const [draft, setDraft] = useState(() => toInputDate(new Date()))
  const [asOn, setAsOn] = useState(draft)

  const report = useAsync(
    () => rpc<BalanceSheetReport>('BalanceSheetService', 'GetBalanceSheetAsync', { toDate: endOfDay(asOn) }),
    [asOn]
  )

  // Same check the WPF screen ran after the report: P&L from the start of the Indian financial year.
  const health = useAsync(
    () =>
      rpc<FinancialHealth>('FinancialHealthService', 'ComputeAsync', {
        fyStart: startOfDay(toInputDate(financialYearStart(parseDay(asOn)))),
        asOfDate: endOfDay(asOn)
      }),
    [asOn]
  )

  const refresh = (): void => {
    setAsOn(draft)
    report.reload()
    health.reload()
  }

  const data = report.data
  const isEmpty = !!data && data.assets.length === 0 && data.liabilities.length === 0
  const mongo = (session?.databaseType ?? '').toLowerCase().includes('mongo')

  return (
    <div className="page">
      <style>{'.bs-group > summary::-webkit-details-marker{display:none}.bs-group[open] .bs-chevron{transform:rotate(90deg)}.bs-chevron{transition:transform .12s}'}</style>

      <div className="row wrap" style={{ alignItems: 'flex-end' }}>
        <h2 className="grow">Balance Sheet</h2>
        <Field label="As on">
          <input className="input" type="date" style={{ width: 160 }} value={draft} onChange={(e) => setDraft(e.target.value)} />
        </Field>
        <Button variant="primary" disabled={!draft} busy={report.loading} onClick={refresh}>
          {!report.loading && <RefreshCw />}
          Refresh
        </Button>
      </div>

      {report.error ? (
        <LoadError message={`Failed to load Balance Sheet: ${report.error}`} onRetry={refresh} />
      ) : !data ? (
        <Loading label="Preparing Balance Sheet…" />
      ) : isEmpty ? (
        <Card>
          <Empty title="No balances to show">
            {!session?.hasDatabaseConfig
              ? 'No database is configured yet. Set one up in Settings, then run a sync.'
              : mongo
                ? 'The Balance Sheet reads the SQL tables and is not available for a MongoDB connection.'
                : 'No asset or liability groups were found. Run a master sync so that groups and ledgers are available.'}
          </Empty>
        </Card>
      ) : (
        <div className="grid cols-2" style={{ alignItems: 'start', opacity: report.loading ? 0.6 : 1 }}>
          <Side title="Liabilities" totalLabel="Total Liabilities" groups={data.liabilities} total={data.totalLiabilities} />
          <Side title="Assets" totalLabel="Total Assets" groups={data.assets} total={data.totalAssets} />
        </div>
      )}

      {!report.error && data && !(isEmpty && (mongo || !session?.hasDatabaseConfig)) && (
        health.error ? (
          <LoadError message={`The financial health check failed: ${health.error}`} onRetry={health.reload} />
        ) : !health.data ? (
          <Loading label="Checking that the books balance…" />
        ) : (
          <HealthPanel health={health.data} />
        )
      )}
    </div>
  )
}
