# Sync engine tests

Two levels, both runnable on Windows, macOS or Linux with the .NET 8 SDK.

## Unit tests — `tests/Acczite.Sync.Tests`

```
dotnet test tests/Acczite.Sync.Tests
```

No database, no Tally, no network. They compile the same shared source files as `engine/`
(headless, no WPF) and cover:

- reading Tally values the same way under any Windows locale (amounts, rates, quantities, dates,
  `&#4; Primary`, LINEERROR);
- the voucher parser against the real TallyPrime export in `DayBook-utf8.xml` (a Payment debits
  the expense: negative AMOUNT = debit), item invoices whose sales ledger is under the stock line,
  inventory-only vouchers, unbalanced vouchers;
- database settings → connection strings (passwords with `;` `=` quotes), Tally address parsing
  (host, IPv6, `https://` with `user:password@` sent as Basic auth);
- day-window scheduling, pause/cancel not jamming the next sync, and the licence gate blocking
  every way of starting a sync (and blocking when the gate itself fails).

## End-to-end tests — `tests/e2e`

```
MYSQL_HOME=/path/to/mysql-8.4 tests/e2e/run.sh          # MongoDB and MySQL
tests/e2e/run.sh mongo                                   # MongoDB only
```

Starts, in a temporary folder: a fake Tally XML server (`fake_tally.py`, 529 vouchers over
2024–2026 shaped like real Tally output), a fake Acczite sign-in API (`fake_api.py`), throwaway
`mongod`/`mysqld` servers and the real engine. Then drives the engine's HTTP API and checks the
saved data against the fake Tally's own totals:

1. full sync: every voucher saved, debit/credit per ledger equal to Tally's, masters (group
   nature, opening balances, GSTIN), no duplicates; on MySQL also the report tables and monthly
   snapshots;
2. the same full sync again changes nothing;
3. a voucher altered, one deleted and a back-dated one added in Tally all arrive with an Auto
   (delta) sync of a handful of requests;
4. a delta with no changes stays cheap;
5. a company that is not open is refused with a clear message;
6. Tally (or a VCC tunnel / network link) dropping requests mid-sync is retried and the result
   is exact;
7. a long outage fails the run cleanly, and the next sync delivers everything without duplicates.

What these do **not** prove: behaviour of a real TallyPrime (exact TDL syntax, field names such as
ALTVCHID/ALTMSTID, Tally's own performance), SQL Server, or the WPF screens. Those need a Windows
machine with TallyPrime; see ROADMAP.md, Phase 1.

`fake_tally.py` can also be run on its own for UI work: `python3 -I tests/e2e/fake_tally.py 19001`
(company "Demo Traders Pvt Ltd"; controls at `POST /__control`, see the file header).
