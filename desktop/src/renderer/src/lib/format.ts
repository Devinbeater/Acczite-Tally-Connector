const number = new Intl.NumberFormat('en-IN')
const money = new Intl.NumberFormat('en-IN', { style: 'currency', currency: 'INR', maximumFractionDigits: 2 })
const moneyWhole = new Intl.NumberFormat('en-IN', { style: 'currency', currency: 'INR', maximumFractionDigits: 0 })
const compact = new Intl.NumberFormat('en-IN', { notation: 'compact', maximumFractionDigits: 1 })

export const fmt = {
  int: (value: number | null | undefined): string => number.format(Math.round(value ?? 0)),
  num: (value: number | null | undefined, digits = 2): string =>
    (value ?? 0).toLocaleString('en-IN', { minimumFractionDigits: digits, maximumFractionDigits: digits }),
  money: (value: number | null | undefined): string => money.format(value ?? 0),
  moneyWhole: (value: number | null | undefined): string => moneyWhole.format(value ?? 0),
  compact: (value: number | null | undefined): string => compact.format(value ?? 0),
  /** Accounting style: absolute amount with a Dr/Cr suffix; positive is debit. */
  drCr: (value: number | null | undefined): string => {
    const v = value ?? 0
    if (v === 0) return money.format(0)
    return `${money.format(Math.abs(v))} ${v > 0 ? 'Dr' : 'Cr'}`
  },
  percent: (value: number | null | undefined, digits = 1): string => `${(value ?? 0).toFixed(digits)}%`,
  date: (value: string | Date | null | undefined): string => {
    const d = toDate(value)
    return d ? d.toLocaleDateString('en-IN', { day: '2-digit', month: 'short', year: 'numeric' }) : '—'
  },
  dateTime: (value: string | Date | null | undefined): string => {
    const d = toDate(value)
    return d
      ? d.toLocaleString('en-IN', { day: '2-digit', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' })
      : '—'
  },
  time: (value: string | Date | null | undefined): string => {
    const d = toDate(value)
    return d ? d.toLocaleTimeString('en-IN', { hour12: false }) : '—'
  }
}

function toDate(value: string | Date | null | undefined): Date | null {
  if (!value) return null
  const d = value instanceof Date ? value : new Date(value)
  return Number.isNaN(d.getTime()) ? null : d
}

/** yyyy-MM-dd for <input type="date">, in local time. */
export function toInputDate(date: Date): string {
  const y = date.getFullYear()
  const m = String(date.getMonth() + 1).padStart(2, '0')
  const d = String(date.getDate()).padStart(2, '0')
  return `${y}-${m}-${d}`
}

/** Start of the Indian financial year (1 April) containing the given date. */
export function financialYearStart(date = new Date()): Date {
  const year = date.getMonth() >= 3 ? date.getFullYear() : date.getFullYear() - 1
  return new Date(year, 3, 1)
}

/** Turns rows into CSV text, quoting where needed. */
export function toCsv(headers: string[], rows: (string | number | null | undefined)[][]): string {
  const cell = (v: string | number | null | undefined): string => {
    const text = v === null || v === undefined ? '' : String(v)
    return /[",\n\r]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text
  }
  return [headers, ...rows].map((row) => row.map(cell).join(',')).join('\r\n')
}
