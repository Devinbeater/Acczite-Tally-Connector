import { useState, type CSSProperties } from 'react'
import { RefreshCw } from 'lucide-react'
import { rpc } from '../lib/api'
import { useAsync } from '../lib/useAsync'
import { useSession } from '../lib/session'
import { financialYearStart, fmt, toInputDate } from '../lib/format'
import { Button, Card, Empty, Field, Loading, LoadError, Notice } from '../components/ui'

// Shapes returned by PandLService.GetPandLReportAsync (Services/Reports/PandLService.cs).
interface PLLedger {
  ledgerName: string
  amount: number
}

interface PLGroup {
  groupName: string
  totalAmount: number
  ledgers: PLLedger[]
}

interface PandLReport {
  directIncomes: PLGroup[]
  directExpenses: PLGroup[]
  indirectIncomes: PLGroup[]
  indirectExpenses: PLGroup[]
  totalDirectIncome: number
  totalDirectExpense: number
  totalIndirectIncome: number
  totalIndirectExpense: number
  grossProfit: number
  netProfit: number
  isProfit: boolean
  fromDate: string
  toDate: string
}

interface Range {
  from: string
  to: string
}

/** The service takes whole days; send local dates without a time zone so the day is not shifted. */
const startOfDay = (day: string): string => `${day}T00:00:00`
const endOfDay = (day: string): string => `${day}T23:59:59.999`

function defaultRange(): Range {
  // Current Indian financial year: 1 April to today.
  return { from: toInputDate(financialYearStart()), to: toInputDate(new Date()) }
}

function GroupList({ groups }: { groups: PLGroup[] }) {
  if (groups.length === 0) return <p className="muted small" style={{ padding: '6px 0' }}>No entries in this period.</p>
  return (
    <div className="stack" style={{ gap: 8 }}>
      {groups.map((group) => (
        <div key={group.groupName}>
          <div className="row between" style={{ fontWeight: 600 }}>
            <span>{group.groupName}</span>
            <span className="num">{fmt.money(group.totalAmount)}</span>
          </div>
          {group.ledgers.map((ledger) => (
            <div key={ledger.ledgerName} className="row between muted" style={{ paddingLeft: 16, fontSize: 13, lineHeight: 1.7 }}>
              <span>{ledger.ledgerName}</span>
              <span className="num">{fmt.money(ledger.amount)}</span>
            </div>
          ))}
        </div>
      ))}
    </div>
  )
}

function SectionHeading({ children }: { children: string }) {
  return (
    <div style={{ background: 'var(--surface-2)', borderRadius: 'var(--radius-sm)', padding: '6px 10px', fontSize: 12, fontWeight: 700, letterSpacing: '0.05em', color: 'var(--muted)' }}>
      {children}
    </div>
  )
}

function toneStyle(profit: boolean): CSSProperties {
  return profit
    ? { background: 'var(--ok-soft)', border: '1px solid #bbf7d0', color: 'var(--ok)' }
    : { background: 'var(--danger-soft)', border: '1px solid #fecaca', color: 'var(--danger)' }
}

function GrossDivider({ label, amount, profit }: { label: string; amount: number; profit: boolean }) {
  return (
    <div className="row between" style={{ ...toneStyle(profit), borderRadius: 'var(--radius-sm)', padding: '8px 10px', fontWeight: 600 }}>
      <span>{label}</span>
      <span className="num">{fmt.money(amount)}</span>
    </div>
  )
}

function ResultBadge({ label, amount, style }: { label: string; amount: number; style: CSSProperties }) {
  return (
    <div style={{ ...style, borderRadius: 'var(--radius-sm)', padding: '8px 16px', textAlign: 'right' }}>
      <div style={{ fontSize: 11, fontWeight: 700 }}>{label}</div>
      <div className="num" style={{ fontSize: 16, fontWeight: 600 }}>{fmt.money(amount)}</div>
    </div>
  )
}

export default function ProfitAndLossPage() {
  const { session } = useSession()
  const [draft, setDraft] = useState<Range>(defaultRange)
  const [range, setRange] = useState<Range>(draft)

  const report = useAsync(
    () => rpc<PandLReport>('PandLService', 'GetPandLReportAsync', { fromDate: startOfDay(range.from), toDate: endOfDay(range.to) }),
    [range.from, range.to]
  )

  const invalid = !draft.from || !draft.to || draft.from > draft.to
  const refresh = (): void => {
    setRange(draft)
    report.reload()
  }

  const data = report.data
  const gross = data?.grossProfit ?? 0
  const net = data?.netProfit ?? 0
  const grossIsProfit = gross >= 0
  const netIsProfit = net >= 0
  const isEmpty =
    !!data &&
    data.directIncomes.length + data.directExpenses.length + data.indirectIncomes.length + data.indirectExpenses.length === 0

  return (
    <div className="page">
      <Card>
        <div className="row wrap" style={{ alignItems: 'flex-end' }}>
          <div className="grow">
            <h2>Profit &amp; Loss Account</h2>
            <p className="muted small">Trading Account and Profit &amp; Loss Statement</p>
          </div>
          {data && !isEmpty && (
            <>
              <ResultBadge label={grossIsProfit ? 'Gross Profit' : 'Gross Loss'} amount={Math.abs(gross)} style={toneStyle(grossIsProfit)} />
              <ResultBadge
                label={netIsProfit ? 'Net Profit' : 'Net Loss'}
                amount={Math.abs(net)}
                style={{ background: netIsProfit ? 'var(--teal)' : 'var(--danger)', color: '#fff', border: '1px solid transparent' }}
              />
            </>
          )}
          <Field label="From">
            <input className="input" type="date" style={{ width: 150 }} value={draft.from} max={draft.to || undefined} onChange={(e) => setDraft({ ...draft, from: e.target.value })} />
          </Field>
          <Field label="To">
            <input className="input" type="date" style={{ width: 150 }} value={draft.to} min={draft.from || undefined} onChange={(e) => setDraft({ ...draft, to: e.target.value })} />
          </Field>
          <Button variant="primary" disabled={invalid} busy={report.loading} onClick={refresh}>
            {!report.loading && <RefreshCw />}
            Refresh
          </Button>
        </div>
      </Card>

      {draft.from && draft.to && draft.from > draft.to && <Notice tone="warn">The From date must not be after the To date.</Notice>}

      {report.error ? (
        <LoadError message={`Failed to load P&L: ${report.error}`} onRetry={report.reload} />
      ) : !data ? (
        <Loading label="Preparing Profit & Loss…" />
      ) : isEmpty ? (
        <Card>
          <Empty title="No income or expense entries">
            {!session?.hasDatabaseConfig
              ? 'No database is configured yet. Set one up in Settings, then run a sync.'
              : `Nothing was posted to income or expense ledgers between ${fmt.date(startOfDay(range.from))} and ${fmt.date(startOfDay(range.to))}. Check the period, or run a sync.`}
          </Empty>
        </Card>
      ) : (
        <>
          <div className="grid cols-2" style={{ alignItems: 'start', opacity: report.loading ? 0.6 : 1 }}>
            <Card title="Expenditure">
              <div className="stack">
                <SectionHeading>TRADING ACCOUNT</SectionHeading>
                <GroupList groups={data.directExpenses} />
                <GrossDivider label={grossIsProfit ? 'Gross Profit' : 'Gross Loss'} amount={Math.abs(gross)} profit={grossIsProfit} />
                <SectionHeading>PROFIT &amp; LOSS ACCOUNT</SectionHeading>
                <GroupList groups={data.indirectExpenses} />
              </div>
            </Card>
            <Card title="Income">
              <div className="stack">
                <SectionHeading>TRADING ACCOUNT</SectionHeading>
                <GroupList groups={data.directIncomes} />
                {!grossIsProfit && <GrossDivider label="Gross Loss" amount={Math.abs(gross)} profit={false} />}
                <SectionHeading>PROFIT &amp; LOSS ACCOUNT</SectionHeading>
                <GroupList groups={data.indirectIncomes} />
              </div>
            </Card>
          </div>

          <div className="grid cols-2">
            <div className="card row between" style={{ background: 'var(--danger-soft)', borderColor: '#fecaca', fontWeight: 700, color: '#991b1b' }}>
              <span>Total Expenditure</span>
              <span className="num">{fmt.money(data.totalDirectExpense + data.totalIndirectExpense)}</span>
            </div>
            <div className="card row between" style={{ background: 'var(--ok-soft)', borderColor: '#bbf7d0', fontWeight: 700, color: '#166534' }}>
              <span>Total Income</span>
              <span className="num">{fmt.money(data.totalDirectIncome + data.totalIndirectIncome)}</span>
            </div>
          </div>
        </>
      )}
    </div>
  )
}
