// Full sync through the Electron UI against a real TallyPrime. See README.md.
// Read-only towards Tally: the engine only sends Export requests.
import { _electron as electron } from 'playwright-core'
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const [, , appDir, dotnet, shots, standinState, tallyHost] = process.argv
mkdirSync(shots, { recursive: true })
writeFileSync(join(standinState, 'mode'), 'active')

const app = await electron.launch({
  executablePath: join(appDir, 'node_modules/electron/dist/Electron.app/Contents/MacOS/Electron'),
  args: [appDir, `--user-data-dir=${mkdtempSync(join(tmpdir(), 'acczite-tally-'))}`],
  env: { ...process.env, ACCZITE_DOTNET: dotnet, DOTNET_ROOT: join(dotnet, '..'), ApiBaseUrl: 'http://127.0.0.1:47940',
         LICENSE_TEST_PUBLIC_KEY_FILE: join(standinState, 'server.pub.pem'), LICENSE_ENFORCEMENT_ENABLED: 'true' }
})
const errors = []
const page = await app.firstWindow()
page.on('console', (m) => m.type() === 'error' && errors.push(m.text()))
page.on('pageerror', (e) => errors.push(String(e)))
await page.setViewportSize({ width: 1360, height: 860 })
const wait = (ms) => page.waitForTimeout(ms)
const shot = (n) => page.screenshot({ path: join(shots, `${n}.png`) })
const text = async (sel = '.content') => ((await page.locator(sel).first().innerText().catch(() => '')) || '').replace(/\s+/g, ' ')
const dialogs = async () => { const out = []; while (await page.locator('.dialog').count()) { out.push((await page.locator('.dialog').innerText()).replace(/\n+/g, ' | ').slice(0, 300)); await page.locator('.dialog button').last().click(); await wait(300) } return out }
const engine = (method, path, body) => page.evaluate(([m, p, b]) => window.acczite.request(m, p, b), [method, path, body])
const go = async (r) => { await page.evaluate((h) => { location.hash = h }, '#/' + r); await wait(2500) }
const t0 = Date.now(); const ts = () => `${((Date.now() - t0) / 1000).toFixed(0).padStart(4)}s`

await page.getByText('Sign in to your workspace').waitFor({ timeout: 90000 })
await page.locator('input').nth(0).fill('admin@demo.in')
await page.locator('input').nth(1).fill('correct')
await page.getByRole('button', { name: /login to workspace/i }).click()
await page.locator('.sidebar').waitFor({ timeout: 30000 })
await wait(2500); await dialogs()
await page.evaluate(() => { localStorage.setItem('acczite.setup.done', '1'); localStorage.setItem('acczite.tour.seen', '1') })
console.log(ts(), 'signed in; licence:', JSON.stringify((await engine('GET', '/license')).data).slice(0, 120))

// Configuration, as the Settings and Database screens would save it.
const tallyCfg = { host: tallyHost, xmlPort: 9000, odbcPort: 9000, hostingType: 'third-party' }
console.log(ts(), 'PUT /config/tally ->', JSON.stringify(await engine('PUT', '/config/tally', tallyCfg)).slice(0, 200))
const dbCfg = { dbType: 'MongoDB', mongoUri: 'mongodb://127.0.0.1:27017/acczite_tallytest', database: '' } // name in the URI, as the Database screen sends it
console.log(ts(), 'POST /config/database/test ->', JSON.stringify(await engine('POST', '/config/database/test', dbCfg)).slice(0, 200))
console.log(ts(), 'PUT /config/database ->', JSON.stringify(await engine('PUT', '/config/database', dbCfg)).slice(0, 200))

// Connection test (Settings → Test connection).
const diag = await engine('POST', '/tally/diagnose')
console.log(ts(), 'diagnose ->', JSON.stringify(diag).slice(0, 900))
await go('settings'); await dialogs(); await shot('01-settings')

// Sync setup screen: companies and collections from Tally.
await go('sync')
await page.getByRole('button', { name: /sync everything now/i }).waitFor({ timeout: 60000 })
for (let i = 0; i < 40 && !(await page.getByRole('button', { name: /sync everything now/i }).isEnabled()); i++) await wait(1000)
const cols = await engine('GET', '/tally/collections')
const c = cols.data ?? {}
console.log(ts(), 'collections: connected=', c.connected, '| company=', c.companyName, '| companies=', JSON.stringify(c.companies), '|', c.statusMessage)
console.log('   ', JSON.stringify((c.collections ?? []).map((x) => `${x.name}:${x.count ?? '?'}`)).slice(0, 900))
console.log(ts(), 'period select =', await page.getByLabel('Period to sync').inputValue().catch(() => '?'),
  '| button enabled =', await page.getByRole('button', { name: /sync everything now/i }).isEnabled())
await shot('02-sync-setup')

// One click, exactly as a customer would.
await page.getByRole('button', { name: /sync everything now/i }).click()
await wait(2000)
console.log(ts(), 'after click: hash=', await page.evaluate(() => location.hash), 'dialogs=', JSON.stringify(await dialogs()))
let last = ''; let s = {}
for (let i = 0; i < 400; i++) {
  s = (await engine('GET', '/sync/state')).data ?? {}
  const line = `${s.status} | ${s.currentStage} | ${s.currentStageDetail ?? ''} | ${s.progressPercent}% | fetched ${s.fetchedCount} saved ${s.savedCount} skipped ${s.skippedCount} errors ${s.totalErrors}`
  if (line !== last) { console.log(ts(), line.slice(0, 220)); last = line }
  if (i === 5) await shot('03-sync-running')
  if (i > 3 && !s.isSyncing) break
  await wait(1500)
}
await wait(1500); console.log(ts(), 'final state:', JSON.stringify(s).slice(0, 700))
console.log(ts(), 'dialogs:', JSON.stringify(await dialogs()))
await shot('04-sync-finished')
const logs = (await engine('GET', '/sync/logs')).data ?? []
console.log(ts(), `engine log (${logs.length} lines, last 45):`)
for (const l of logs.slice(-45)) console.log('   ', String(l.timestamp).slice(11, 19), (l.level ?? '').padEnd(7), (l.module ?? '').padEnd(10), String(l.message).slice(0, 200))

// Every screen that shows synced data.
for (const r of ['dashboard', 'pulse', 'ledgers', 'vouchers', 'daybook', 'trial-balance', 'profit-loss', 'balance-sheet', 'inventory', 'gst', 'sync-monitor', 'integration-hub', 'timeline']) {
  await go(r)
  const d = await dialogs()
  await shot(`10-${r}`)
  console.log(ts(), r.padEnd(16), (await text()).slice(0, 260), d.length ? ' DIALOGS:' + JSON.stringify(d) : '')
}
console.log('console errors:', JSON.stringify(errors).slice(0, 1500))
await app.close()
