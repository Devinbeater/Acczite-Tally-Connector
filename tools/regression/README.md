# End-to-end regression checks

These scripts drive the built Electron app (with its engine) against a **real TallyPrime**. They cover problems the unit tests in `engine/Tests` cannot reach. Each problem was found only on real Tally, never on the fake.

They are for development machines. They sign in to the licence stand-in server (`tools/licence-stand-in`), never to the real backend. They read from Tally and write only to the MongoDB you point them at.

## What you need

- **The app and engine, built:**

  ```
  cd desktop && npm ci && npx electron-vite build
  cd engine && dotnet build -c Debug
  ```

- **Tally:** TallyPrime with a company open, reachable over HTTP. For example, Tally in a Windows VM at `10.211.55.3:9000`. If anyone else uses the same Tally, agree turns first: two clients at once have hung it.
- **MongoDB:** a throwaway instance at `127.0.0.1:27017`. Never point these scripts at a shared or production database.
- **The licence stand-in:**

  ```
  python3 tools/licence-stand-in/server.py --port 47940 --state-dir <temp folder>
  ```

- **The script dependency:** `npm install` in this folder.

## Common arguments

| Argument | Meaning |
|---|---|
| `<desktop>` | Path to the `desktop` folder |
| `<dotnet>` | The `dotnet` executable |
| `<state-dir>` | The stand-in's state folder |
| `<tally-host>` | Tally's address, for example `10.211.55.3` |

Set `ACCZITE_ENGINE_PATH` to the built `Acczite.Engine.dll` you want to test.

## The checks

### `tallywalk.mjs`: full sync through the UI

```
node tallywalk.mjs <desktop> <dotnet> <shots-dir> <state-dir> <tally-host>
```

The script signs in, saves the Tally address and the MongoDB connection, and runs the connection test. It then presses "Sync everything now", follows the sync to the end, and opens every data screen.

**Expected:** the sync ends with `Success`. Each date window reads only its own vouchers: the total read is close to the number of vouchers, not that number times the number of windows. No console errors.

**Compare the data:** check the saved MongoDB data against the company's known figures. For the test company:
- 48 vouchers under "Acczite Test …" ledgers, totalling 227,600;
- Sales 16, Receipt 16, Purchase 8, Payment 8.

### `addressrace.mjs`: Tally address change and the circuit breaker

```
python3 slow_reset_server.py 47960 4 &
node addressrace.mjs <desktop> <dotnet> <state-dir> <tally-host> 47960
```

**Scenario 1:** a refused address opens the breaker, then the real address is saved.
- **Expected:** the next test answers `RunningWithCompany` at once.
- **Before the fix:** it was blocked with "Circuit Open (180s remaining)".

**Scenario 2:** a request to the old address fails about 4 s after the address was changed.
- **Expected:** that failure is logged "not counted", and the next test against the real address succeeds.

### `isodb.mjs`: MongoDB isolation

```
node isodb.mjs <desktop> <dotnet> <state-dir> <tally-host>
```

**Step 1: a separate database name the URI does not carry must be refused.** Both `PUT /config/database` and the test endpoint must say so.

**Step 2: sync into two databases.** The script syncs into `mongodb://127.0.0.1:27017/acczite_iso_a`, then switches to `…/acczite_iso_b` in the same session and syncs again. It prints both run IDs.

**Check afterwards with `mongosh`:**
- Both databases hold the same master collections (`accountinggroups`, `ledgers`, `vouchertypes`, …) and the same voucher count.
- Every voucher's `syncRunId` is the run for its own database.
- No `acczite_master` database was created.
- **Before the fix:** the second database got vouchers but no masters.
