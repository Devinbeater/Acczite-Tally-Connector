import { join } from 'node:path'
import { writeFile } from 'node:fs/promises'
import { app, BrowserWindow, dialog, ipcMain, shell } from 'electron'
import { Engine } from './engine'

const engine = new Engine()
let mainWindow: BrowserWindow | null = null

const ALLOWED_METHODS = new Set(['GET', 'POST', 'PUT', 'DELETE'])

function isSafeExternalUrl(url: string): boolean {
  try {
    return new URL(url).protocol === 'https:'
  } catch {
    return false
  }
}

function createWindow(): void {
  const window = new BrowserWindow({
    width: 1360,
    height: 860,
    minWidth: 1024,
    minHeight: 680,
    show: false,
    backgroundColor: '#F4F7F7',
    title: 'Acczite',
    autoHideMenuBar: true,
    webPreferences: {
      preload: join(__dirname, '../preload/index.js'),
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true
    }
  })
  mainWindow = window

  window.once('ready-to-show', () => window.show())
  window.on('closed', () => {
    if (mainWindow === window) mainWindow = null
  })

  // The UI is a single local page: nothing may navigate away or open app windows.
  window.webContents.setWindowOpenHandler(({ url }) => {
    if (isSafeExternalUrl(url)) void shell.openExternal(url)
    return { action: 'deny' }
  })
  window.webContents.on('will-navigate', (event, url) => {
    if (url !== window.webContents.getURL()) event.preventDefault()
  })

  const devUrl = process.env.ELECTRON_RENDERER_URL
  if (!app.isPackaged && devUrl) void window.loadURL(devUrl)
  else void window.loadFile(join(__dirname, '../renderer/index.html'))
}

function registerIpc(): void {
  // Only our own window may talk to the engine.
  const fromMainWindow = (event: Electron.IpcMainInvokeEvent): boolean =>
    mainWindow !== null && event.sender === mainWindow.webContents

  ipcMain.handle('engine:request', async (event, method: unknown, path: unknown, body: unknown) => {
    if (!fromMainWindow(event)) return { ok: false, status: 403, data: { error: 'Forbidden' } }
    if (typeof method !== 'string' || !ALLOWED_METHODS.has(method) || typeof path !== 'string' || !path.startsWith('/') || path.startsWith('//')) {
      return { ok: false, status: 400, data: { error: 'Invalid engine request.' } }
    }
    return engine.request(method, path, body)
  })

  ipcMain.handle('engine:status', (event) => (fromMainWindow(event) ? engine.status : { state: 'stopped', reason: 'Forbidden' }))
  ipcMain.handle('engine:restart', (event) => (fromMainWindow(event) ? engine.restart() : engine.status))

  ipcMain.handle('shell:openExternal', async (event, url: unknown) => {
    if (fromMainWindow(event) && typeof url === 'string' && isSafeExternalUrl(url)) await shell.openExternal(url)
  })

  ipcMain.handle('file:saveText', async (event, suggestedName: unknown, content: unknown) => {
    if (!fromMainWindow(event) || !mainWindow || typeof suggestedName !== 'string' || typeof content !== 'string') return null
    const result = await dialog.showSaveDialog(mainWindow, { defaultPath: suggestedName })
    if (result.canceled || !result.filePath) return null
    await writeFile(result.filePath, content, 'utf8')
    return result.filePath
  })

  ipcMain.handle('app:version', () => app.getVersion())

  engine.on('event', (payload) => mainWindow?.webContents.send('engine:event', payload))
  engine.on('status', (status) => mainWindow?.webContents.send('engine:status', status))
}

// Two copies would mean two engines polling the same Tally, so allow only one.
if (!app.requestSingleInstanceLock()) {
  app.quit()
} else {
  app.on('second-instance', () => {
    if (!mainWindow) return
    if (mainWindow.isMinimized()) mainWindow.restore()
    mainWindow.focus()
  })

  app.whenReady().then(() => {
    app.setAppUserModelId('in.acczite.desktop')
    registerIpc()
    createWindow()
    void engine.start()

    app.on('activate', () => {
      if (BrowserWindow.getAllWindows().length === 0) createWindow()
    })
  })

  app.on('window-all-closed', () => {
    if (process.platform !== 'darwin') app.quit()
  })

  let disposed = false
  app.on('before-quit', (event) => {
    if (disposed) return
    event.preventDefault()
    void engine.dispose().finally(() => {
      disposed = true
      app.quit()
    })
  })
}
