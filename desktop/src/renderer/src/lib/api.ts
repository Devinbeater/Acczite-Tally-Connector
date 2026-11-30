// Thin client for the local engine. Everything goes through the preload bridge;
// the renderer never opens a network connection itself.

export class EngineError extends Error {
  constructor(
    message: string,
    readonly status: number,
    /** The engine's JSON error body, e.g. { error, licenceExpired, licenceStatus } on a 402. */
    readonly body: unknown = null
  ) {
    super(message)
    this.name = 'EngineError'
  }
}

type Method = 'GET' | 'POST' | 'PUT' | 'DELETE'

async function call<T>(method: Method, path: string, body?: unknown): Promise<T> {
  const response = await window.acczite.request(method, path, body)
  if (!response.ok) {
    const data = response.data as { error?: string } | null
    throw new EngineError(data?.error ?? `The request failed (${response.status}).`, response.status, response.data)
  }
  return response.data as T
}

function withQuery(path: string, query?: Record<string, string | number | boolean | null | undefined>): string {
  if (!query) return path
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(query)) {
    if (value !== null && value !== undefined && value !== '') params.set(key, String(value))
  }
  const text = params.toString()
  return text ? `${path}?${text}` : path
}

export const api = {
  get: <T>(path: string, query?: Record<string, string | number | boolean | null | undefined>) =>
    call<T>('GET', withQuery(path, query)),
  post: <T>(path: string, body?: unknown) => call<T>('POST', path, body ?? {}),
  put: <T>(path: string, body?: unknown) => call<T>('PUT', path, body ?? {}),
  delete: <T>(path: string) => call<T>('DELETE', path)
}

/**
 * Calls a method on one of the engine's business services, e.g.
 * rpc<TrialBalanceRow[]>('TrialBalanceService', 'GetTrialBalanceAsync', { asOf })
 * Argument names match the C# parameter names (case-insensitive). GET /rpc lists what is available.
 */
export function rpc<T>(service: string, method: string, args: Record<string, unknown> = {}): Promise<T> {
  return call<T>('POST', `/rpc/${encodeURIComponent(service)}/${encodeURIComponent(method)}`, args)
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}
