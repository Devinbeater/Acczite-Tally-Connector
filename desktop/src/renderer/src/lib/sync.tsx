import { createContext, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { api } from './api'

export interface SyncState {
  status: 'Idle' | 'Running' | 'Success' | 'Failed' | 'Cancelled' | string
  isSyncing: boolean
  isPaused: boolean
  failureReason: string
  currentStage: string
  currentStageDetail: string
  progressPercent: number
  isProgressIndeterminate: boolean
  progressCaption: string
  fetchedCount: number
  savedCount: number
  skippedCount: number
  totalErrors: number
  totalRecordsSynced: number
  vouchersPerSecond: number
  memoryUsage: string
  syncMode: string
  batchSize: number
  currentBatchVouchers: number
  interBatchDelayMs: number
  liveWindowHours: number
  liveDelayMs: number
  liveRetries: number
  tallyHealth: string
  isTallyConnected: boolean
  isMongoConnected: boolean
  mongoQueueDepth: number
  lastMongoProjectedAt: string | null
  mongoProjectionLagMs: number
  replayQueueSize: number
  lastBackgroundSync: string | null
  lastSyncTime: string | null
  checkpointStatus: string
  lastBatchSummary: string
  circuitOpen: boolean
  circuitCooldownSeconds: number
  lifecycle: string
  owner: string
  isContinuous: boolean
  entities: { entityName: string; lastSync: string | null; recordsSynced: number; syncStatus: string }[]
  deadLetters: { tallyMasterId: string; reference: string; error: string; timestamp: string }[]
}

export interface SyncLog {
  timestamp: string
  message: string
  level: string
  module: string
}

export interface SyncResult {
  runId: string
  outcome: 'completed' | 'empty' | 'failed' | 'cancelled' | 'ignored' | 'error'
  message: string | null
  totalRecordsSynced: number
  vouchersPerSecond: number
}

interface SyncContextValue {
  state: SyncState | null
  logs: SyncLog[]
  /** Result of the most recent manual sync; cleared by `acknowledgeResult`. */
  lastResult: SyncResult | null
  acknowledgeResult: () => void
  clearLogs: () => void
}

const MAX_LOGS = 1000
const SyncContext = createContext<SyncContextValue | null>(null)

export function SyncProvider({ children }: { children: ReactNode }) {
  const [state, setState] = useState<SyncState | null>(null)
  const [logs, setLogs] = useState<SyncLog[]>([])
  const [lastResult, setLastResult] = useState<SyncResult | null>(null)

  // Log lines can arrive in bursts; batch them into one render per frame.
  const pending = useRef<SyncLog[]>([])
  const frame = useRef<number | null>(null)

  useEffect(() => {
    let cancelled = false
    api
      .get<SyncState>('/sync/state')
      .then((s) => !cancelled && setState(s))
      .catch(() => undefined)
    api
      .get<SyncLog[]>('/sync/logs')
      .then((l) => !cancelled && setLogs(l.slice(-MAX_LOGS)))
      .catch(() => undefined)

    const flush = (): void => {
      frame.current = null
      const batch = pending.current
      pending.current = []
      if (batch.length > 0) setLogs((prev) => [...prev, ...batch].slice(-MAX_LOGS))
    }

    const unsubscribe = window.acczite.onEvent((event) => {
      if (event.type === 'state') setState(event.data as SyncState)
      else if (event.type === 'sync.finished') setLastResult(event.data as SyncResult)
      else if (event.type === 'log') {
        pending.current.push(event.data as SyncLog)
        if (frame.current === null) frame.current = requestAnimationFrame(flush)
      }
    })

    return () => {
      cancelled = true
      unsubscribe()
      if (frame.current !== null) cancelAnimationFrame(frame.current)
    }
  }, [])

  const value = useMemo<SyncContextValue>(
    () => ({
      state,
      logs,
      lastResult,
      acknowledgeResult: () => setLastResult(null),
      clearLogs: () => setLogs([])
    }),
    [state, logs, lastResult]
  )

  return <SyncContext.Provider value={value}>{children}</SyncContext.Provider>
}

export function useSync(): SyncContextValue {
  const value = useContext(SyncContext)
  if (!value) throw new Error('useSync must be used inside SyncProvider')
  return value
}
