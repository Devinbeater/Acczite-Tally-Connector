import { useEffect, useMemo, useState, type ReactNode } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { RefreshCw } from 'lucide-react'
import { rpc } from '../lib/api'
import { fmt } from '../lib/format'
import { useAsync } from '../lib/useAsync'
import { Badge, Button, Card, Empty, LoadError, Loading, Notice, Tabs } from '../components/ui'

// Shapes of the MongoDB documents returned by HrService (MongoDocuments/Hr*.cs).
interface HrAttendance {
  id: string
  employee: string
  employeeCode: string | null
  name: string | null
  department: string | null
  date: string
  period: string | null
  status: string | null
  checkIn: string | null
  checkOut: string | null
  hoursWorked: string | null
  organizationAssigned: string
}

interface HrPayroll {
  id: string
  employee: string
  period: string | null
  organizationAssigned: string
  salaryStructure: { basic: number; hra: number; allowances: unknown } | null
  deductions: { pf: number; tax: number; tds: number; other: number } | null
  gross: number
  totalDeductions: number
  net: number
  status: string | null
}

interface HrEmployee {
  id: string
  employeeCode: string | null
  name: string | null
  email: string | null
  phone: string | null
  department: string | null
  designation: string | null
  status: string | null
  organizationAssigned: string
}

interface HrData {
  attendance: HrAttendance[]
  payroll: HrPayroll[]
  employees: HrEmployee[]
}

type TabId = 'attendance' | 'payroll' | 'employees'

// Same order as the WPF TabControl: Attendance (0), Payroll (1), Employees (2).
const TABS: { id: TabId; label: string }[] = [
  { id: 'attendance', label: 'Attendance' },
  { id: 'payroll', label: 'Payroll' },
  { id: 'employees', label: 'Employees' }
]

/**
 * /payroll opens on the payroll tab; /attendance and /hr open on attendance.
 * Another screen (global search) may ask for a tab with navigate('/hr', { state: { tab: 'employees' } }).
 */
function initialTab(pathname: string, state: unknown): TabId {
  const wanted = (state as { tab?: unknown } | null)?.tab
  if (wanted === 'attendance' || wanted === 'payroll' || wanted === 'employees') return wanted
  return pathname === '/payroll' ? 'payroll' : 'attendance'
}

function hhmm(value: string | null): string {
  if (!value) return ''
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) return ''
  return d.toLocaleTimeString('en-IN', { hour: '2-digit', minute: '2-digit', hour12: false })
}

function statusTone(status: string | null): 'ok' | 'warn' | 'danger' | 'info' | undefined {
  const s = (status ?? '').toLowerCase()
  if (!s) return undefined
  if (s === 'present' || s === 'paid' || s === 'approved' || s === 'active' || s === 'processed') return 'ok'
  if (s === 'absent' || s === 'rejected' || s === 'failed' || s === 'inactive' || s === 'terminated') return 'danger'
  if (s.includes('leave') || s.includes('half') || s === 'late' || s === 'pending' || s === 'draft') return 'warn'
  return 'info'
}

function StatusBadge({ status }: { status: string | null }) {
  if (!status) return null
  return <Badge tone={statusTone(status)}>{status}</Badge>
}

function isMongoProblem(message: string): boolean {
  return /mongo/i.test(message)
}

export default function HrManagementPage() {
  const { pathname, state } = useLocation()
  const navigate = useNavigate()
  const [tab, setTab] = useState<TabId>(() => initialTab(pathname, state))

  useEffect(() => {
    setTab(initialTab(pathname, state))
  }, [pathname, state])

  // The WPF screen loads all three lists together and every Refresh button reloads all of them.
  const hr = useAsync<HrData>(async () => {
    const [attendance, payroll, employees] = await Promise.all([
      rpc<HrAttendance[] | null>('HrService', 'GetAttendanceAsync'),
      rpc<HrPayroll[] | null>('HrService', 'GetPayrollAsync'),
      rpc<HrEmployee[] | null>('HrService', 'GetEmployeesAsync')
    ])
    return { attendance: attendance ?? [], payroll: payroll ?? [], employees: employees ?? [] }
  }, [])

  const employeeById = useMemo(() => {
    const map = new Map<string, HrEmployee>()
    for (const e of hr.data?.employees ?? []) map.set(e.id, e)
    return map
  }, [hr.data])

  const data = hr.data
  const count = data ? data[tab].length : 0

  let body: ReactNode
  if (hr.loading && !data) {
    body = <Loading label="Loading HR records…" />
  } else if (hr.error) {
    body = (
      <div style={{ padding: 18 }}>
        {isMongoProblem(hr.error) ? (
          <Notice
            tone="warn"
            action={
              <div className="row">
                <Button size="small" onClick={() => navigate('/database')}>Database settings</Button>
                <Button size="small" onClick={hr.reload}>Try again</Button>
              </div>
            }
          >
            <strong>HR records need a MongoDB connection.</strong>
            <div>
              Attendance, payroll and employee records are read from the Acczite cloud database (MongoDB).
              They are not available while the connector is set up with a different database.
            </div>
            <div className="small" style={{ marginTop: 6 }}>{hr.error}</div>
          </Notice>
        ) : (
          <LoadError message={`Failed to load HR data: ${hr.error}`} onRetry={hr.reload} />
        )}
      </div>
    )
  } else if (!data) {
    body = <Loading label="Loading HR records…" />
  } else if (tab === 'attendance') {
    body = data.attendance.length === 0 ? (
      <Empty title="No attendance records">No attendance has been recorded for this organization.</Empty>
    ) : (
      <div className="table-wrap" style={{ flex: 1 }}>
        <table className="table">
          <thead>
            <tr>
              <th style={{ width: 130 }}>Date</th>
              <th>Employee</th>
              <th style={{ width: 120 }}>Status</th>
              <th style={{ width: 100 }}>Check In</th>
              <th style={{ width: 100 }}>Check Out</th>
              <th style={{ width: 100 }}>Hours</th>
              <th>Dept</th>
            </tr>
          </thead>
          <tbody>
            {data.attendance.map((r) => (
              <tr key={r.id}>
                <td>{fmt.date(r.date)}</td>
                <td>{r.name}</td>
                <td><StatusBadge status={r.status} /></td>
                <td className="mono">{hhmm(r.checkIn)}</td>
                <td className="mono">{hhmm(r.checkOut)}</td>
                <td>{r.hoursWorked}</td>
                <td>{r.department}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    )
  } else if (tab === 'payroll') {
    body = data.payroll.length === 0 ? (
      <Empty title="No payroll records">No payroll has been processed for this organization.</Empty>
    ) : (
      <div className="table-wrap" style={{ flex: 1 }}>
        <table className="table">
          <thead>
            <tr>
              <th style={{ width: 130 }}>Period</th>
              <th>Employee</th>
              <th style={{ width: 120 }}>Status</th>
              <th className="num">Gross</th>
              <th className="num">Deductions</th>
              <th className="num">Net Pay</th>
            </tr>
          </thead>
          <tbody>
            {data.payroll.map((r) => {
              const employee = employeeById.get(r.employee)
              return (
                <tr key={r.id}>
                  <td>{r.period}</td>
                  <td>
                    {employee?.name ?? <span className="muted">Not in employee list</span>}
                    {employee?.employeeCode && <span className="muted small"> · {employee.employeeCode}</span>}
                  </td>
                  <td><StatusBadge status={r.status} /></td>
                  <td className="num">{fmt.num(r.gross)}</td>
                  <td className="num">{fmt.num(r.totalDeductions)}</td>
                  <td className="num" style={{ fontWeight: 600 }}>{fmt.num(r.net)}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    )
  } else {
    body = data.employees.length === 0 ? (
      <Empty title="No employees">No employees are registered for this organization.</Empty>
    ) : (
      <div className="table-wrap" style={{ flex: 1 }}>
        <table className="table">
          <thead>
            <tr>
              <th style={{ width: 120 }}>Code</th>
              <th>Name</th>
              <th>Designation</th>
              <th>Dept</th>
              <th>Email</th>
            </tr>
          </thead>
          <tbody>
            {data.employees.map((r) => (
              <tr key={r.id}>
                <td className="mono">{r.employeeCode}</td>
                <td>{r.name}</td>
                <td>{r.designation}</td>
                <td>{r.department}</td>
                <td>{r.email}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    )
  }

  return (
    <div className="page fill">
      <p className="muted">View employee attendance and payroll records.</p>

      <div className="row between wrap">
        <Tabs tabs={TABS} value={tab} onChange={setTab} />
        <div className="row">
          {data && !hr.error && (
            <span className="muted small">
              {fmt.int(count)} {count === 1 ? 'record' : 'records'}
              {tab !== 'employees' && count >= 500 ? ' (latest 500)' : ''}
            </span>
          )}
          <Button busy={hr.loading} onClick={hr.reload}>
            {!hr.loading && <RefreshCw />}
            Refresh
          </Button>
        </div>
      </div>

      <Card flush className="grow" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
        {body}
      </Card>
    </div>
  )
}
