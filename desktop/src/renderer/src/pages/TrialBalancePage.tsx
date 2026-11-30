import { useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { AlertTriangle, CheckCircle2, Folder } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { fmt, toInputDate } from '../lib/format'
import { Card, Empty, Field, LoadError, Loading } from '../components/ui'

// Services/Reports/TrialBalanceService.cs (only the members this screen reads)
interface TrialBalanceLedger {
  ledgerId: string
  ledgerName: string
  debitBalance: number
  creditBalance: number
}

interface TrialBalanceGroup {
  groupName: string
  totalDebit: number
  totalCredit: number
  ledgers: TrialBalanceLedger[]
  childGroups: TrialBalanceGroup[]
}

interface TrialBalanceReport {
  assets: TrialBalanceGroup[]
  liabilities: TrialBalanceGroup[]
  incomes: TrialBalanceGroup[]
  expenses: TrialBalanceGroup[]
  totalDebit: number
  totalCredit: number
  differenceAmount: number
  isBalanced: boolean
  validationWarnings: string[]
}

interface Row {
  key: string
  kind: 'section' | 'group' | 'ledger'
  name: string
  depth: number
  debit: number
  credit: number
}

/** Same order as the Windows app: group, its ledgers, then its child groups. */
function flatten(report: TrialBalanceReport): Row[] {
  const rows: Row[] = []

  const addGroup = (group: TrialBalanceGroup, depth: number, path: string): void => {
    const key = `${path}/${group.groupName}`
    rows.push({ key: `g:${key}`, kind: 'group', name: group.groupName, depth, debit: group.totalDebit, credit: group.totalCredit })
    for (const ledger of group.ledgers ?? []) {
      rows.push({
        key: `l:${key}/${ledger.ledgerId}/${ledger.ledgerName}`,
        kind: 'ledger',
        name: ledger.ledgerName,
        depth: depth + 1,
        debit: ledger.debitBalance,
        credit: ledger.creditBalance
      })
    }
    for (const child of group.childGroups ?? []) addGroup(child, depth + 1, key)
  }

  const addSection = (header: string, groups: TrialBalanceGroup[] | undefined): void => {
    if (!groups || groups.length === 0) return
    rows.push({ key: `s:${header}`, kind: 'section', name: header.toUpperCase(), depth: 0, debit: 0, credit: 0 })
    for (const group of groups) addGroup(group, 0, header)
  }

  addSection('Assets', report.assets)
  addSection('Liabilities', report.liabilities)
  addSection('Incomes', report.incomes)
  addSection('Expenses', report.expenses)
  return rows
}

export default function TrialBalancePage() {
  const navigate = useNavigate()
  const [asOf, setAsOf] = useState(() => toInputDate(new Date()))

  const report = useAsync(() => {
    // End of the chosen day, local time: a point-in-time cut-off. fromDate is left out, so the
    // service uses the Tally opening balances plus every transaction up to that moment.
    let asOfDate: string | null = null
    if (asOf) {
      const [y, m, d] = asOf.split('-').map(Number)
      asOfDate = new Date(y, m - 1, d, 23, 59, 59, 999).toISOString()
    }
    return rpc<TrialBalanceReport>('TrialBalanceService', 'GenerateTrialBalanceAsync', { asOfDate })
  }, [asOf])

  const rows = useMemo(() => (report.data ? flatten(report.data) : []), [report.data])

  const openLedger = (ledgerName: string): void => {
    if (!ledgerName) return
    // Financial year start (1 April) up to the as-of date, both as UTC wall-clock, as the Windows app passed them.
    const day = asOf || toInputDate(new Date())
    const [y, m] = day.split('-').map(Number)
    const fyYear = m >= 4 ? y : y - 1
    const params = new URLSearchParams({
      ledgerName,
      from: `${fyYear}-04-01T00:00:00+00:00`,
      to: `${day}T23:59:59+00:00`
    })
    navigate(`/ledger-drilldown?${params.toString()}`)
  }

  const data = report.data
  const hasRows = rows.length > 0

  return (
    <div className="page fill">
      <Card>
        <div className="row wrap" style={{ alignItems: 'center' }}>
          <div className="grow" style={{ minWidth: 220 }}>
            <h2 style={{ color: 'var(--teal)' }}>Master Trial Balance</h2>
            <span className="muted">Aggregated account hierarchy from Tally</span>
          </div>

          {data && hasRows && (
            <>
              <div style={{ background: 'var(--ok-soft)', borderRadius: 'var(--radius-sm)', padding: '8px 14px', textAlign: 'right' }}>
                <div className="small" style={{ fontWeight: 700, color: 'var(--ok)' }}>Total Debit</div>
                <div className="num" style={{ fontSize: 16, fontWeight: 600, color: 'var(--ok)' }}>{fmt.money(data.totalDebit)}</div>
              </div>
              <div style={{ background: 'var(--danger-soft)', borderRadius: 'var(--radius-sm)', padding: '8px 14px', textAlign: 'right' }}>
                <div className="small" style={{ fontWeight: 700, color: 'var(--danger)' }}>Total Credit</div>
                <div className="num" style={{ fontSize: 16, fontWeight: 600, color: 'var(--danger)' }}>{fmt.money(data.totalCredit)}</div>
              </div>
            </>
          )}

          <div style={{ width: 170 }}>
            <Field label="As of Date">
              <input className="input" type="date" value={asOf} onChange={(e) => setAsOf(e.target.value)} />
            </Field>
          </div>

          {data && hasRows && (
            <div
              className="row"
              style={{
                gap: 8,
                padding: '8px 12px',
                borderRadius: 'var(--radius-sm)',
                fontWeight: 600,
                background: data.isBalanced ? 'var(--ok-soft)' : 'var(--danger-soft)',
                color: data.isBalanced ? 'var(--ok)' : 'var(--danger)'
              }}
            >
              {data.isBalanced ? <CheckCircle2 size={18} /> : <AlertTriangle size={18} />}
              {data.isBalanced ? 'Balanced' : `Difference: ${fmt.money(data.differenceAmount)}`}
            </div>
          )}
        </div>
      </Card>

      <Card flush className="grow" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
        {report.error ? (
          <div style={{ padding: 18 }}>
            <LoadError message={report.error} onRetry={report.reload} />
          </div>
        ) : !data ? (
          <Loading label="Generating trial balance…" />
        ) : !hasRows ? (
          <Empty title="No trial balance to show">
            {(data.validationWarnings ?? []).length > 0
              ? data.validationWarnings.join(' ')
              : 'No accounting groups were found. Run a synchronization first.'}
          </Empty>
        ) : (
          <>
            <div className="table-wrap" style={{ flex: 1, opacity: report.loading ? 0.6 : 1 }}>
              <table className="table">
                <thead>
                  <tr>
                    <th>Particulars</th>
                    <th className="num" style={{ width: 200 }}>Debit Balance</th>
                    <th className="num" style={{ width: 200 }}>Credit Balance</th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((row) =>
                    row.kind === 'section' ? (
                      <tr key={row.key}>
                        <td colSpan={3} style={{ fontWeight: 700, letterSpacing: '0.06em', color: 'var(--teal)', background: 'var(--teal-soft)' }}>{row.name}</td>
                      </tr>
                    ) : row.kind === 'group' ? (
                      <tr key={row.key} style={{ fontWeight: 600, background: 'var(--surface-2)' }}>
                        <td style={{ paddingLeft: 12 + row.depth * 22 }}>
                          <span className="row" style={{ gap: 8 }}>
                            <Folder size={15} style={{ flex: 'none', color: 'var(--gold)' }} />
                            {row.name}
                          </span>
                        </td>
                        <td className="num">{fmt.money(row.debit)}</td>
                        <td className="num">{fmt.money(row.credit)}</td>
                      </tr>
                    ) : (
                      <tr
                        key={row.key}
                        className="clickable"
                        tabIndex={0}
                        title="Double-click to open the ledger's entries"
                        onDoubleClick={() => openLedger(row.name)}
                        onKeyDown={(e) => e.key === 'Enter' && openLedger(row.name)}
                      >
                        <td style={{ paddingLeft: 12 + row.depth * 22 }}>{row.name}</td>
                        <td className="num">{row.debit !== 0 ? fmt.money(row.debit) : ''}</td>
                        <td className="num">{row.credit !== 0 ? fmt.money(row.credit) : ''}</td>
                      </tr>
                    )
                  )}
                </tbody>
              </table>
            </div>
            <div className="muted small" style={{ padding: '8px 12px', borderTop: '1px solid var(--border)' }}>
              Double-click a ledger (or press Enter on it) to see its entries for the financial year.
            </div>
          </>
        )}
      </Card>
    </div>
  )
}
