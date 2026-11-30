# Acczite roadmap: Electron app and Tally on cloud

Last updated: 30 November 2026

## Goal

One Acczite desktop app that syncs from Tally wherever the customer runs it:

1. TallyPrime on the customer's own Windows PC.
2. Official TallyPrime Cloud Access (TPCA), which the customer uses in a browser.
3. The older official hosting, TallyPrime powered by AWS.
4. Third-party hosted Tally (remote desktop on a provider's Windows server) and customer-run cloud servers.

All four use the same C# sync engine and the same 28 Electron screens. Acczite never asks for, stores or transmits a customer's Tally.NET password or Secure PIN.

## The fact that shapes everything

A Tally cloud login is not a data connection. Tally has no public cloud API. Its data interface is an HTTP/XML (and ODBC) listener inside the running TallyPrime program, with no login of its own, and it accepts writes as well as reads. So for every hosting type the question is the same: **how does the Acczite engine reach that listener safely?**

| Where Tally runs | How the engine reaches it | Where the engine runs | Status of the route |
|---|---|---|---|
| Customer's Windows PC | `127.0.0.1` and Tally's port | Same PC | Standard; what the app does today |
| Official TPCA | Tally's VCC client forwards Tally's port to the customer's Windows PC ("Sync with Local Applications") | Customer's Windows PC | **Unconfirmed.** Tally's own help pages disagree on whether TPCA accounts have this yet. See Phase 2. |
| TallyPrime powered by AWS | Same VCC forwarding | Customer's Windows PC | Documented by Tally for these accounts |
| Third-party hosted Tally | Either install Acczite inside the hosted Windows session, or reach the server's Tally port over a VPN or an IP-restricted firewall rule | Inside the session, or on the customer's PC | Depends on each provider's rules |
| Any host that allows neither | A small connector beside Tally that dials out to the Acczite backend | Beside Tally | Not built; needs backend work (Phase 6) |

Third-party programs cannot be installed inside TPCA at all (it runs Tally on Linux under Wine), so for official cloud the VCC route is the only one.

## Where we are

Built and checked on a Mac development machine:

- **Headless engine** (`engine/`): the existing sync and report services run without WPF, behind a token-protected local API. Builds with 0 errors.
- **Electron app** (`desktop/`): 28 screens converted. Starts and stops the engine, allows one running copy, never exposes the engine token to the UI.
- **Tally connection settings**: host and port are configurable (nothing is fixed to port 9000), with a "Where does Tally run?" choice that shows the right setup steps for each hosting type.
- **Connection test**: reports which layer failed: server name not found, port blocked, nothing listening, a different program on the port, Tally running with no company open, or ready.
- **Database logins** removed from the source code; settings are stored encrypted per Windows user.
- **First-run setup guide, guided tour, one-click sync and licence status**: added by a parallel work stream; all screens load in a scripted walkthrough, the wizard beyond its first step and the tour are not yet reviewed in detail.
- **Licence enforcement in the engine**: an expired licence blocks every way of starting a sync and switches background sync off.

Not yet done or not yet proven:

- Nothing has run on Windows. The installer has never been built.
- No sync has run against a real Tally from the new app.
- SQL-backed screens (Daybook, Trial Balance, P&L, Balance Sheet, GST, Reports) have only been seen empty.
- No test of any kind against a cloud-hosted Tally.
- Old database passwords are still in the public GitHub history.

## Release blockers

These must be closed before any production release. They are recorded here so the checkpoint commits do not hide them.

### 1. Licence verification fails open

**Today:** the engine asks the Acczite server for the licence at `/api/tally-connector/license`. That route does not exist yet. When the call fails for any reason (no route, server down, no internet) the engine falls back to the "expired" flag captured at sign-in, and syncing is allowed unless that flag says expired. A customer whose licence lapses after sign-in, or who blocks the licence call, keeps syncing.

**What is already enforced:** when the engine does know the licence is expired, every way of starting a sync is refused inside the engine (not only in the UI), and background sync switches off within about 15 seconds.

**Required before release:**

| Situation | Behaviour |
|---|---|
| Licence verified as valid by the server | Sync allowed |
| Licence expired | Sync blocked |
| Licence server cannot be reached and no earlier verification | New syncs blocked until it can |
| Licence server cannot be reached, earlier verification exists | Sync allowed only inside a short, fixed grace period |

The grace period cannot be made safe by the desktop app alone, because a clock or a saved file on the customer's PC can be changed. It needs the backend to issue a signed licence statement with its own expiry, which the engine checks with a built-in public key. So this depends on the licensing backend (Phase 5). Switching to "block when unverified" before that route exists would stop every customer from syncing.

### 2. Subscription packages and prices

The hardcoded ₹999 / ₹2,499 / ₹6,999 cards have been removed. Packages and prices now come only from the server; until it supplies them the Subscription screen says packages are unavailable, with a retry and a link to the Acczite website. Real package names, prices and durations are still needed from the business.

### 3. Database changes need a migration for existing customers

The sync rework changed three table rules: `SyncMetadata` no longer has a foreign key to `Company`, the voucher-number index is no longer unique, and `LedgerEntries.LedgerGroup` allows empty values. The app's "create missing tables" step does not alter existing tables, so a database created by an earlier version keeps the old rules and syncs can fail on them. Existing customers must not be asked to recreate their database. Needed: a script per database type (MySQL, SQL Server) that drops the foreign key, replaces the unique index with a plain one and relaxes the column, safe to run twice, plus a start-up check that detects an old database and says what to run. Owner: the sync-engine work. MongoDB is unaffected.

### 4. Old database passwords in the public repository history

Removed from the code, still in GitHub history. Rotate them.

## Phases

Phases 0 to 2 are in order. Phase 3 runs alongside them. Phases 4 to 6 depend on what Phase 2 finds and on customer demand.

### Phase 0: Make it safe to continue

| Work | Done when |
|---|---|
| Rotate the MySQL and MongoDB passwords that were in the public repository; restrict those database ports by IP | Old passwords no longer work |
| Commit the current work on a branch and review it | Engine, desktop and shared-code changes are in version control |
| Add an automatic build: engine, WPF app, and the Electron type-check and build | A broken build is caught on every push |

### Phase 1: Prove the Electron app on Windows with local Tally

This is the release gate for replacing the WPF app. No cloud work is needed for it.

| Work | Done when |
|---|---|
| Build the Windows installer (`npm run dist:win`) with a self-contained engine | Installs and starts on a clean Windows PC without admin rights and without .NET installed |
| Full sync from a real TallyPrime company into MySQL, SQL Server and MongoDB | Record counts match Tally for masters and vouchers |
| Open every screen with real data | No errors; figures on Trial Balance, P&L and Balance Sheet agree with Tally |
| Failure cases: Tally closed mid-sync, company closed, cancel, pause and resume, app closed during sync | Each ends in a clear message and the next sync recovers |
| Confirm settings and session survive a restart | Database settings and login persist (Windows only; they do not on a Mac) |

### Phase 2: Official Tally cloud through VCC

**Step 1 is a go/no-go check and needs no development.** With one real TPCA customer account, on a Windows PC:

1. In the Tally Self Service Portal, look for "Sync with Local Applications" and enable it for the user.
2. Install VCC Client 1.2 or later, sign in, start "Sync with Local Apps", and wait for it to show Started.
3. Open TallyPrime in the cloud and load a company.
4. Note the host and port under Sync Connectivity Information.
5. In Acczite, choose "TallyPrime Cloud Access", enter that port, and press Test connection.

If the option is missing from the portal, ask Tally to enable it for the account. If Tally says it is not offered on TPCA, official cloud cannot be supported until Tally changes that, and effort should move to Phase 4.

If step 1 passes:

| Work | Done when |
|---|---|
| Full sync through VCC, including a large company | Counts match; note the speed compared with local Tally |
| Behaviour when VCC is stopped, the cloud Tally session is closed, or the internet drops mid-sync | Sync pauses or fails cleanly and resumes without duplicate or missing vouchers |
| Find out whether ODBC is forwarded as well as HTTP, and on which port | Settings either supports it or hides ODBC for cloud |
| Check Tally's stated limit of one user with this permission at a time (taken from Tally's FAQ; not yet verified by us) | The app's guidance says who should run the sync |
| Customer setup guide with screenshots | A customer can connect without a support call |
| Repeat the test on a "powered by AWS" account if any customer still has one | Works, or is documented as unsupported |

### Phase 3: Make the sync engine dependable (runs alongside)

Owned by the sync-engine work already under way. These matter more on cloud, where links are slower and Tally is less reachable.

| Work | Why |
|---|---|
| Sync deletions | Vouchers deleted in Tally currently stay in Acczite forever |
| Reliable incremental sync using Tally's change counters | Avoids re-reading everything over a slow link |
| Timeouts, batch sizes and retry suited to remote connections | Large requests can hang Tally |
| Fix the MongoDB field-name mismatch between sync writer and readers | Voucher detail and a ledger's recent transactions are empty today |
| Make every screen work on both MongoDB and SQL, or state clearly which need which | Today some screens read only one of them |
| Automated tests using the sample Tally XML in the repo and a fake Tally server | The engine has no tests |
| Fix the known report defects: GST taxable value, inventory search across organisations, voucher search scope | Wrong numbers on screen |

### Phase 4: Third-party hosted Tally

| Work | Done when |
|---|---|
| Install and run Acczite inside a hosted remote-desktop session beside Tally | Works on at least two providers your customers use |
| Several users on one hosted server | Each user's Acczite talks to the right Tally; document that the first Tally to start owns the port and how to give each user their own |
| Remote host mode (engine on the customer's PC, Tally on the server) over a VPN or IP-restricted port | Connection test and a full sync pass; the security warning in Settings stays |
| Per-provider notes: what to ask the provider for | A short page per provider |

### Phase 5: Backend support (in the backend repository, not this one)

| Work | Why |
|---|---|
| Register each installed copy of Acczite against an organisation, with its own revocable credential | Know which devices sync for which customer; cut one off without changing passwords |
| Heartbeat, last sync time and sync history per device | Support can see whether a customer's sync is running |
| Store connection details as information only (hosting type, company name, status) | The address `127.0.0.1` means the customer's PC, never the backend |
| Move database writes behind the Acczite API | Installed copies stop holding database logins at all |

### Phase 6: Outbound connector (only if Phase 4 shows the need)

For hosts where Acczite can be installed beside Tally but the customer wants to control sync from elsewhere, or where no inbound port can be opened. The engine keeps an authenticated outbound connection to the backend and runs sync jobs sent to it. Depends on Phase 5. Tally publishes a reference design for this pattern.

### Phase 7: Retire the WPF app

After Phase 1 has passed and the Electron app has been in customers' hands without regressions: stop building the WPF app, remove `Views/`, `ViewModels/` and the WPF project, and move the shared C# into the engine project.

## What we are deliberately not building

- **Separate connection classes per hosting type.** Local Tally, VCC and a remote server are all the same thing to the engine: an HTTP request to a host and port. They differ in setup steps and in what a failure means, which the Settings guidance and the connection test already cover. A separate code path is only justified for the outbound connector in Phase 6.
- **Any login to Tally's cloud by Acczite.** No stored Tally.NET credentials, no automating the browser.
- **Opening Tally's port to the internet.** Remote access is VPN or IP-restricted only.

## Open questions

1. Is "Sync with Local Applications" actually available on your customers' TPCA accounts? (Phase 2, step 1.)
2. Which third-party hosting providers do your customers use? This decides how much of Phase 4 is needed.
3. Should Acczite keep letting each customer choose their own database, or should all data go to the Acczite backend? This decides the size of Phase 5.
4. Is the Register screen needed in the desktop app? It was not carried over because the old one never called the server.
