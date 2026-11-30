// Regression check for the Tally address race (circuit breaker), driven through the Electron app.
// 1) A refused address opens the breaker; saving the real address must make Tally usable at once.
// 2) A request to an old address that fails after the address changed must not count.
import { _electron as electron } from 'playwright-core'
import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const [, , appDir, dotnet, standinState, tallyHost, slowPort] = process.argv
writeFileSync(join(standinState, 'mode'), 'active')
const app = await electron.launch({
  executablePath: join(appDir, 'node_modules/electron/dist/Electron.app/Contents/MacOS/Electron'),
  args: [appDir, `--user-data-dir=${mkdtempSync(join(tmpdir(), 'acczite-race-'))}`],
  env: { ...process.env, ACCZITE_DOTNET: dotnet, DOTNET_ROOT: join(dotnet, '..'), ApiBaseUrl: 'http://127.0.0.1:47940',
         LICENSE_TEST_PUBLIC_KEY_FILE: join(standinState, 'server.pub.pem') }
})
const page = await app.firstWindow()
const wait = (ms) => page.waitForTimeout(ms)
const engine = (m, p, b) => page.evaluate(([m, p, b]) => window.acczite.request(m, p, b), [m, p, b])
const setTally = (host, port) => engine('PUT', '/config/tally', { host, xmlPort: port, odbcPort: port, hostingType: 'third-party' })
const testXml = async () => { const t = Date.now(); const r = await engine('POST', '/tally/test-xml'); return `${r.data?.status} in ${((Date.now() - t) / 1000).toFixed(1)}s` }
const logsSince = async (n) => ((await engine('GET', '/sync/logs')).data ?? []).slice(n)
const logCount = async () => ((await engine('GET', '/sync/logs')).data ?? []).length
const show = (lines) => lines.filter((l) => /CIRCUIT|TALLY/.test(l.module) && !/Waiting for Tally Gate|TALLY→/.test(l.message))
  .forEach((l) => console.log('     ', String(l.timestamp).slice(11, 19), l.level.padEnd(7), l.module.padEnd(8), String(l.message).slice(0, 190)))

await page.getByText('Sign in to your workspace').waitFor({ timeout: 90000 })
await page.locator('input').nth(0).fill('admin@demo.in')
await page.locator('input').nth(1).fill('correct')
await page.getByRole('button', { name: /login to workspace/i }).click()
await page.locator('.sidebar').waitFor({ timeout: 30000 })
await wait(2000)

console.log('== Scenario 1: breaker opened by a refused address, then the real address is saved')
await setTally('127.0.0.1', 9) // nothing listens: refused
let mark = await logCount()
console.log('   test at 127.0.0.1:9 ->', await testXml())
console.log('   again (breaker should block) ->', await testXml())
show(await logsSince(mark))
mark = await logCount()
await setTally(tallyHost, 9000)
console.log(`   saved ${tallyHost}:9000; test at once ->`, await testXml())
show(await logsSince(mark))

console.log('== Scenario 2: a request to the old address fails after the address changed')
await setTally('127.0.0.1', Number(slowPort))
mark = await logCount()
const pending = page.evaluate(() => window.acczite.request('POST', '/tally/test-xml')) // held ~4 s by the slow server, then reset
await wait(1000)
await setTally(tallyHost, 9000)
const first = await pending
console.log('   old-address request finished ->', first.data?.status)
console.log(`   test at ${tallyHost}:9000 ->`, await testXml())
show(await logsSince(mark))
await app.close()
