/// <reference types="vite/client" />
import type { AccziteBridge } from '../../shared/bridge'

declare global {
  interface Window {
    acczite: AccziteBridge
  }
}
