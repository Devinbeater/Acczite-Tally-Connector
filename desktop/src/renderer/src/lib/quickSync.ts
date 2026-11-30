import { api } from './api'
import { financialYearStart, toInputDate } from './format'

/** How far back a sync reads. "changes" continues from where the last sync stopped. */
export type SyncPeriod = 'changes' | 'this-fy' | 'two-fy' | 'custom'

export const SYNC_PERIODS: { id: SyncPeriod; label: string; hint: string }[] = [
  { id: 'changes', label: 'Only what changed', hint: 'Continues from where the last sync stopped. Fastest.' },
  { id: 'this-fy', label: 'This financial year', hint: 'Reads everything again from 1 April of this financial year.' },
  { id: 'two-fy', label: 'This and last financial year', hint: 'Reads everything again from 1 April of last financial year.' },
  { id: 'custom', label: 'Choose dates', hint: 'Reads everything again between the two dates you pick.' }
]

/** Start date (yyyy-MM-dd) for a period, or null when the sync should continue from its checkpoint. */
export function periodStart(period: SyncPeriod, customFrom: string): string | null {
  if (period === 'changes') return null
  if (period === 'custom') return customFrom || null
  const start = financialYearStart()
  if (period === 'two-fy') start.setFullYear(start.getFullYear() - 1)
  return toInputDate(start)
}

export interface SyncRequest {
  /** yyyy-MM-dd, or null to continue from the last checkpoint. */
  from: string | null
  /** yyyy-MM-dd; today when left out. */
  to?: string | null
  /** Empty means every collection Tally reports. */
  collections?: string[]
  mode?: 'Auto' | 'Delta' | 'Full'
}

/** Starts a manual sync. Whole days in local time: start of the first day to the end of the last. */
export function startSync({ from, to, collections = [], mode = 'Auto' }: SyncRequest): Promise<{ runId: string }> {
  const last = to || toInputDate(new Date())
  return api.post<{ runId: string }>('/sync/start', {
    fromDate: from ? new Date(`${from}T00:00:00`).toISOString() : null,
    toDate: new Date(`${last}T23:59:59`).toISOString(),
    mode,
    collections
  })
}
