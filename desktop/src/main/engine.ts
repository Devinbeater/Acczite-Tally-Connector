import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { existsSync, mkdirSync } from 'node:fs'
import { join } from 'node:path'
import { EventEmitter } from 'node:events'
import { app } from 'electron'
import type { EngineEvent, EngineResponse, EngineStatus } from '../shared/bridge'

const READY_MARKER = 'ACCZITE_ENGINE_READY '
const START_TIMEOUT_MS = 60_000
const MAX_AUTO_RESTARTS = 3

interface Launch {
  command: string
  args: string[]
}

/**
 * Owns the headless .NET engine: starts it, keeps its access token, proxies requests to it
 * and relays its event stream. The token never leaves the main process.
 */
export class Engine extends EventEmitter {
  private child: ChildProcessWithoutNullStreams | null = null
  private port = 0
  private token = ''
  private current: EngineStatus = { state: 'starting' }
  private starting: Promise<EngineStatus> | null = null
  private eventsAbort: AbortController | null = null
  private restarts = 0
  private quitting = false
  private stopping = false

  get status(): EngineStatus {
    return this.current
  }

  start(): Promise<EngineStatus> {
    if (this.starting) return this.starting
    this.starting = this.launch().finally(() => {
      this.starting = null
    })
    return this.starting
  }

  async restart(): Promise<EngineStatus> {
    this.restarts = 0
    await this.stopChild()
    return this.start()
  }

  async dispose(): Promise<void> {
    this.quitting = true
    await this.stopChild()
  }

  async request(method: string, path: string, body?: unknown): Promise<EngineResponse> {
    if (this.current.state !== 'ready') {
      return { ok: false, status: 503, data: { error: 'The sync engine is not running.' } }
    }

    const headers: Record<string, string> = { 'X-Acczite-Engine-Token': this.token }
    const init: RequestInit = { method, headers }
    if (body !== undefined && method !== 'GET') {
      headers['Content-Type'] = 'application/json'
      init.body = JSON.stringify(body)
    }

    try {
      const response = await fetch(`http://127.0.0.1:${this.port}${path}`, init)
      const text = await response.text()
      let data: unknown = null
      if (text.length > 0) {
        try {
          data = JSON.parse(text)
        } catch {
          data = { error: text.slice(0, 500) }
        }
      }
      return { ok: response.ok, status: response.status, data }
    } catch (error) {
      return { ok: false, status: 0, data: { error: `Could not reach the sync engine: ${(error as Error).message}` } }
    }
  }

  private setStatus(status: EngineStatus): void {
    this.current = status
    this.emit('status', status)
  }

  private resolveLaunch(): Launch | { error: string } {
    const override = process.env.ACCZITE_ENGINE_PATH
    if (override) {
      return override.endsWith('.dll')
        ? { command: process.env.ACCZITE_DOTNET ?? 'dotnet', args: [override] }
        : { command: override, args: [] }
    }

    const exe = process.platform === 'win32' ? 'Acczite.Engine.exe' : 'Acczite.Engine'

    if (app.isPackaged) {
      const packaged = join(process.resourcesPath, 'engine', exe)
      return existsSync(packaged) ? { command: packaged, args: [] } : { error: `Engine not found at ${packaged}` }
    }

    // Development: use the engine built by `npm run engine:build`.
    const root = join(app.getAppPath(), '..', 'engine', 'bin')
    for (const config of ['Debug', 'Release']) {
      const dll = join(root, config, 'net8.0', 'Acczite.Engine.dll')
      if (existsSync(dll)) return { command: process.env.ACCZITE_DOTNET ?? 'dotnet', args: [dll] }
    }
    return { error: 'Engine build not found. Run "npm run engine:build" first.' }
  }

  private launch(): Promise<EngineStatus> {
    this.setStatus({ state: 'starting' })

    const target = this.resolveLaunch()
    if ('error' in target) {
      const status: EngineStatus = { state: 'stopped', reason: target.error }
      this.setStatus(status)
      return Promise.resolve(status)
    }

    const dataDir = join(app.getPath('userData'), 'engine')
    mkdirSync(dataDir, { recursive: true })
    this.token = randomBytes(32).toString('hex')

    return new Promise<EngineStatus>((resolve) => {
      let settled = false
      const finish = (status: EngineStatus): void => {
        if (settled) return
        settled = true
        clearTimeout(timer)
        this.setStatus(status)
        resolve(status)
      }

      const child = spawn(target.command, target.args, {
        cwd: dataDir,
        windowsHide: true,
        stdio: ['pipe', 'pipe', 'pipe'],
        env: {
          ...process.env,
          ACCZITE_ENGINE_TOKEN: this.token,
          ACCZITE_DATA_DIR: dataDir,
          ACCZITE_EXIT_ON_STDIN_CLOSE: '1',
          DOTNET_NOLOGO: '1',
          DOTNET_CLI_TELEMETRY_OPTOUT: '1'
        }
      })
      this.child = child

      const timer = setTimeout(() => {
        finish({ state: 'stopped', reason: 'The sync engine did not start in time.' })
        child.kill()
      }, START_TIMEOUT_MS)

      let buffered = ''
      child.stdout.setEncoding('utf8')
      child.stdout.on('data', (chunk: string) => {
        buffered += chunk
        let newline: number
        while ((newline = buffered.indexOf('\n')) >= 0) {
          const line = buffered.slice(0, newline).trim()
          buffered = buffered.slice(newline + 1)
          if (!line.startsWith(READY_MARKER)) continue
          try {
            const info = JSON.parse(line.slice(READY_MARKER.length)) as { port: number }
            this.port = info.port
            finish({ state: 'ready' })
            this.restarts = 0
            void this.pumpEvents()
          } catch {
            finish({ state: 'stopped', reason: 'The sync engine reported an unreadable start-up message.' })
          }
        }
      })

      // Engine diagnostics go to our own stderr; they can include customer data, so no file here.
      child.stderr.setEncoding('utf8')
      child.stderr.on('data', (chunk: string) => {
        if (!app.isPackaged) process.stderr.write(`[engine] ${chunk}`)
      })

      child.on('error', (error) => {
        finish({ state: 'stopped', reason: `Could not start the sync engine: ${error.message}` })
      })

      child.on('exit', (code) => {
        if (this.child === child) this.child = null
        this.eventsAbort?.abort()
        const wasReady = settled && this.current.state === 'ready'
        const intended = this.quitting || this.stopping
        this.stopping = false
        finish({ state: 'stopped', reason: `The sync engine exited during start-up (code ${code ?? 'unknown'}).` })
        if (intended) {
          this.setStatus({ state: 'stopped', reason: 'The sync engine was stopped.' })
          return
        }
        if (!wasReady) return

        this.setStatus({ state: 'stopped', reason: `The sync engine stopped unexpectedly (code ${code ?? 'unknown'}).` })
        if (this.restarts < MAX_AUTO_RESTARTS) {
          this.restarts += 1
          setTimeout(() => {
            if (!this.quitting) void this.start()
          }, 1500 * this.restarts)
        }
      })
    })
  }

  private stopChild(): Promise<void> {
    const child = this.child
    this.eventsAbort?.abort()
    if (!child) return Promise.resolve()

    this.stopping = true
    return new Promise<void>((resolve) => {
      const force = setTimeout(() => child.kill('SIGKILL'), 5000)
      child.once('exit', () => {
        clearTimeout(force)
        resolve()
      })
      // Closing stdin is the engine's cue to shut down cleanly (works on Windows, unlike signals).
      child.stdin.end()
    })
  }

  /** Reads the engine's server-sent events and re-emits them; reconnects while the engine lives. */
  private async pumpEvents(): Promise<void> {
    const abort = new AbortController()
    this.eventsAbort = abort
    const decoder = new TextDecoder()

    while (!abort.signal.aborted && this.current.state === 'ready') {
      try {
        const response = await fetch(`http://127.0.0.1:${this.port}/events`, {
          headers: { 'X-Acczite-Engine-Token': this.token },
          signal: abort.signal
        })
        if (!response.ok || !response.body) throw new Error(`HTTP ${response.status}`)

        let pending = ''
        for await (const chunk of response.body as unknown as AsyncIterable<Uint8Array>) {
          pending += decoder.decode(chunk, { stream: true })
          let boundary: number
          while ((boundary = pending.indexOf('\n\n')) >= 0) {
            const frame = pending.slice(0, boundary)
            pending = pending.slice(boundary + 2)
            const event = parseFrame(frame)
            if (event && event.type !== 'ping') this.emit('event', event)
          }
        }
      } catch {
        // fall through to the retry delay
      }
      if (abort.signal.aborted) return
      await new Promise((r) => setTimeout(r, 1000))
    }
  }
}

function parseFrame(frame: string): EngineEvent | null {
  let type = 'message'
  const data: string[] = []
  for (const line of frame.split('\n')) {
    if (line.startsWith('event:')) type = line.slice(6).trim()
    else if (line.startsWith('data:')) data.push(line.slice(5).trimStart())
  }
  if (data.length === 0) return null
  try {
    return { type, data: JSON.parse(data.join('\n')) }
  } catch {
    return null
  }
}
