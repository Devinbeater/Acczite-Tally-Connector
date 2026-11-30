import { contextBridge, ipcRenderer } from 'electron'
import type { AccziteBridge, EngineEvent, EngineStatus } from '../shared/bridge'

const bridge: AccziteBridge = {
  request: (method, path, body) => ipcRenderer.invoke('engine:request', method, path, body),
  status: () => ipcRenderer.invoke('engine:status'),
  restartEngine: () => ipcRenderer.invoke('engine:restart'),
  onEvent: (listener) => {
    const handler = (_: unknown, event: EngineEvent): void => listener(event)
    ipcRenderer.on('engine:event', handler)
    return () => ipcRenderer.removeListener('engine:event', handler)
  },
  onStatus: (listener) => {
    const handler = (_: unknown, status: EngineStatus): void => listener(status)
    ipcRenderer.on('engine:status', handler)
    return () => ipcRenderer.removeListener('engine:status', handler)
  },
  openExternal: (url) => ipcRenderer.invoke('shell:openExternal', url),
  saveTextFile: (suggestedName, content) => ipcRenderer.invoke('file:saveText', suggestedName, content),
  appVersion: () => ipcRenderer.invoke('app:version')
}

contextBridge.exposeInMainWorld('acczite', bridge)
