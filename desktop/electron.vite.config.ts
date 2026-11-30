import { resolve } from 'node:path'
import { defineConfig } from 'electron-vite'
import react from '@vitejs/plugin-react'
import type { Plugin } from 'vite'

// A strict content policy for the packaged UI. The dev server needs inline scripts for hot reload,
// so the policy is only written into production builds.
const CSP =
  "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self' data:; connect-src 'none'; object-src 'none'; base-uri 'none'; form-action 'none'"

const contentSecurityPolicy = (): Plugin => ({
  name: 'acczite-csp',
  transformIndexHtml: {
    order: 'pre',
    handler: (html, ctx) =>
      html.replace('<!--csp-->', ctx.server ? '' : `<meta http-equiv="Content-Security-Policy" content="${CSP}" />`)
  }
})

export default defineConfig({
  main: {},
  preload: {},
  renderer: {
    resolve: {
      alias: { '@': resolve(__dirname, 'src/renderer/src') }
    },
    plugins: [react(), contentSecurityPolicy()]
  }
})
