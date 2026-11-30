import { useCallback, useEffect, useRef, useState } from 'react'
import { errorMessage } from './api'

export interface AsyncState<T> {
  data: T | undefined
  error: string | null
  loading: boolean
  reload: () => void
}

/**
 * Loads data when the component mounts and whenever `deps` change.
 * A newer load always wins over an older one that finishes late.
 */
export function useAsync<T>(load: () => Promise<T>, deps: readonly unknown[]): AsyncState<T> {
  const [data, setData] = useState<T | undefined>(undefined)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)
  const [tick, setTick] = useState(0)
  const latest = useRef(0)
  const loader = useRef(load)
  loader.current = load

  useEffect(() => {
    const id = ++latest.current
    setLoading(true)
    setError(null)
    loader
      .current()
      .then((value) => {
        if (id === latest.current) setData(value)
      })
      .catch((e: unknown) => {
        if (id === latest.current) setError(errorMessage(e))
      })
      .finally(() => {
        if (id === latest.current) setLoading(false)
      })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, tick])

  const reload = useCallback(() => setTick((t) => t + 1), [])
  return { data, error, loading, reload }
}
