// Contract between the Electron main process and the UI. Imported by both sides.

export type EngineStatus =
  | { state: 'starting' }
  | { state: 'ready' }
  | { state: 'stopped'; reason: string }

export interface EngineResponse {
  ok: boolean
  status: number
  /** Parsed JSON body, or null when the response had none. */
  data: unknown
}

export interface EngineEvent {
  type: string
  data: unknown
}

export interface AccziteBridge {
  /** Calls the local engine. `path` is always relative, e.g. "/session". */
  request(method: 'GET' | 'POST' | 'PUT' | 'DELETE', path: string, body?: unknown): Promise<EngineResponse>
  status(): Promise<EngineStatus>
  restartEngine(): Promise<EngineStatus>
  onEvent(listener: (event: EngineEvent) => void): () => void
  onStatus(listener: (status: EngineStatus) => void): () => void
  openExternal(url: string): Promise<void>
  /** Shows a save dialog and writes the text. Resolves to the chosen path, or null if cancelled. */
  saveTextFile(suggestedName: string, content: string): Promise<string | null>
  appVersion(): Promise<string>
}
