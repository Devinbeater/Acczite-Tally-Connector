// MongoDB isolation check, driven through the Electron app against real Tally:
// sync into database A, switch the URI to database B in the same session, sync again.
import { _electron as electron } from 'playwright-core'
import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const [, , appDir, dotnet, standinState, tallyHost] = process.argv
writeFileSync(join(standinState, 'mode'), 'active')
const app = await electron.launch({
  executablePath: join(appDir, 'node_modules/electron/dist/Electron.app/Contents/MacOS/Electron'),
  args: [appDir, `--user-data-dir=${mkdtempSync(join(tmpdir(), 'acczite-iso-'))}`],
  env: { ...process.env, ACCZITE_DOTNET: dotnet, DOTNET_ROOT: join(dotnet, '..'), ApiBaseUrl: 'http://127.0.0.1:47940',
         LICENSE_TEST_PUBLIC_KEY_FILE: join(standinState, 'server.pub.pem') }
})
const page = await app.firstWindow()
const wait = (ms) => page.waitForTimeout(ms)
const engine = (m, p, b) => page.evaluate(([m, p, b]) => window.acczite.request(m, p, b), [m, p, b])
const j = (x) => JSON.stringify(x).slice(0, 260)

await page.getByText('Sign in to your workspace').waitFor({ timeout: 90000 })
await page.locator('input').nth(0).fill('admin@demo.in')
await page.locator('input').nth(1).fill('correct')
await page.getByRole('button', { name: /login to workspace/i }).click()
await page.locator('.sidebar').waitFor({ timeout: 30000 })
await wait(2000)
await engine('PUT', '/config/tally', { host: tallyHost, xmlPort: 9000, odbcPort: 9000, hostingType: 'third-party' })
await engine('GET', '/tally/collections')

console.log('== Refused: a separate database name the URI does not carry')
const bad = { dbType: 'MongoDB', mongoUri: 'mongodb://127.0.0.1:27017', database: 'acczite_tallytest' }
console.log('   PUT  ->', j(await engine('PUT', '/config/database', bad)))
console.log('   test ->', j(await engine('POST', '/config/database/test', bad)))
console.log('   differs from URI ->', j(await engine('PUT', '/config/database', { dbType: 'MongoDB', mongoUri: 'mongodb://127.0.0.1:27017/acczite_iso_a', database: 'acczite_iso_b' })))

async function syncInto(db) {
  // Exactly what the Database screen sends for MongoDB: the name is in the URI, the field is empty.
  const cfg = { dbType: 'MongoDB', mongoUri: `mongodb://127.0.0.1:27017/${db}`, database: '' }
  console.log(`== Sync into ${db}`)
  console.log('   test ->', j(await engine('POST', '/config/database/test', cfg)))
  console.log('   save ->', j(await engine('PUT', '/config/database', cfg)))
  const today = new Date(); const end = new Date(today.getFullYear(), today.getMonth(), today.getDate(), 23, 59, 59)
  const start = await engine('POST', '/sync/start', { fromDate: null, toDate: end.toISOString(), mode: 'Auto', collections: [] })
  console.log('   start ->', j(start))
  let s = {}
  for (let i = 0; i < 300; i++) {
    await wait(2000)
    s = (await engine('GET', '/sync/state')).data ?? {}
    if (i > 1 && !s.isSyncing) break
  }
  console.log(`   ${s.status}: ${s.currentStageDetail}`)
  const runId = start.data?.runId
  return runId
}

const runA = await syncInto('acczite_iso_a')
const runB = await syncInto('acczite_iso_b')
writeFileSync(join(tmpdir(), 'acczite-iso-runs.json'), JSON.stringify({ runA, runB }))
console.log('runs:', JSON.stringify({ runA, runB }))
await app.close()
