#!/usr/bin/env python3
"""End-to-end sync test: engine (real sync code) ↔ fake Tally ↔ MongoDB or MySQL.

usage: e2e.py <backend: mongo|mysql>     (normally started by run.sh)
Expects these already running: fake_tally on TALLY_PORT, fake_api, the engine on ENGINE_PORT,
and mongod (MONGO_PORT) or mysqld (MYSQL_PORT, root password MYSQL_ROOT_PASSWORD).
Tools: MONGOSH (default "mongosh"), MYSQL_CLIENT (default "mysql").
"""
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

TALLY = f"http://127.0.0.1:{os.environ['TALLY_PORT']}"
ENGINE = f"http://127.0.0.1:{os.environ['ENGINE_PORT']}"
MONGO_URI = f"mongodb://127.0.0.1:{os.environ.get('MONGO_PORT', '27993')}/acc_e2e"
MYSQL_PORT = os.environ.get("MYSQL_PORT", "33061")
MYSQL_PASSWORD = os.environ.get("MYSQL_ROOT_PASSWORD", "p;w='\"x")  # separators on purpose
MONGOSH = os.environ.get("MONGOSH", "mongosh")
MYSQL_CLIENT = os.environ.get("MYSQL_CLIENT", "mysql")
BACKEND = sys.argv[1]
FAILS = []


def call(method, url, body=None, headers=None, timeout=600):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    if data is not None: req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode()
            return r.status, (json.loads(raw) if raw.strip().startswith(("{", "[")) else raw)
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        return e.code, raw


def eng(method, path, body=None):
    return call(method, ENGINE + path, body, {"X-Acczite-Engine-Token": "tok"})


def tally(op, **kw):
    return call("POST", TALLY + "/__control", dict(op=op, **kw))[1]


def check(ok, what):
    print(("PASS  " if ok else "FAIL  ") + what, flush=True)
    if not ok: FAILS.append(what)


def start_sync(mode, from_date=None, to_date=None):
    code, resp = eng("POST", "/sync/start", {"fromDate": from_date, "toDate": to_date, "mode": mode, "collections": [], "batchSize": 50})
    assert code in (200, 202), (code, resp)
    return time.time()


def wait_sync(mode, t0, expect="Success", on_progress=None):
    time.sleep(1)
    while True:
        _, st = eng("GET", "/sync/state")
        if on_progress: on_progress(st)
        if not st.get("isSyncing") and st.get("status") in ("Success", "Failed", "Cancelled") and time.time() - t0 > 2:
            break
        if time.time() - t0 > 1500: raise SystemExit("sync timeout")
        time.sleep(1)
    secs = time.time() - t0
    ok = st["status"] == expect
    detail = st.get("failureReason") or st.get("currentStageDetail") or ""
    check(ok, f"{mode} sync ended {st['status']} in {secs:.0f}s — {detail[:220]}")
    if not ok or st.get("skippedCount"):
        _, logs = eng("GET", "/sync/logs")
        items = logs if isinstance(logs, list) else logs.get("logs", logs.get("items", [])) if isinstance(logs, dict) else []
        for l in [x for x in items if isinstance(x, dict) and x.get("level") in ("ERROR", "WARNING")][-15:]:
            print("      log:", l.get("level"), l.get("message", "")[:240])
    return st


def run_sync(mode, from_date=None, to_date=None, expect="Success"):
    return wait_sync(mode, start_sync(mode, from_date, to_date), expect)


def outage_during(mode, requests, expect, from_date=None, to_date=None, after_saved=25):
    """Starts a sync and, once it has saved some vouchers, drops the next N Tally requests."""
    fired = {"done": False}
    def trigger(st):
        if not fired["done"] and st.get("isSyncing") and (st.get("savedCount") or 0) >= after_saved:
            tally("outage", requests=requests)
            fired["done"] = True
    st = wait_sync(mode, start_sync(mode, from_date, to_date), expect, trigger)
    dropped = tally("state")["outage"]["dropped"]
    tally("outage", requests=0)
    check(fired["done"], f"outage of {requests} requests was triggered mid-sync (dropped so far: {dropped})")
    return st


# ── Reading what the sync saved ──────────────────────────────────────────────

def mongo_eval(js):
    out = subprocess.run([MONGOSH, "--quiet", MONGO_URI, "--eval", js], capture_output=True, text=True, timeout=120)
    if out.returncode != 0: raise RuntimeError(out.stderr)
    return json.loads(out.stdout.strip().splitlines()[-1])


def mysql(sql):
    out = subprocess.run([MYSQL_CLIENT, "-uroot", "-h127.0.0.1", f"-P{MYSQL_PORT}", "acc_e2e", "--batch", "--skip-column-names", "-e", sql],
                         capture_output=True, text=True, timeout=120, env={**os.environ, "MYSQL_PWD": MYSQL_PASSWORD})
    if out.returncode != 0: raise RuntimeError(out.stderr)
    return [line.split("\t") for line in out.stdout.strip().splitlines() if line]


def saved_state():
    """(voucher count, {ledger: [dr, cr]} for vouchers in the books, extra facts)"""
    if BACKEND == "mongo":
        r = mongo_eval("""
          const n = db.vouchers.countDocuments({});
          const agg = db.vouchers.aggregate([{$match:{isCancelled:false,isOptional:false}},{$unwind:'$allLedgerEntries'},
            {$group:{_id:'$allLedgerEntries.ledgerName',dr:{$sum:'$allLedgerEntries.debit'},cr:{$sum:'$allLedgerEntries.credit'}}}]).toArray();
          const dup = db.vouchers.aggregate([{$group:{_id:'$TallyMasterId',c:{$sum:1}}},{$match:{c:{$gt:1}}}]).toArray().length;
          const g = db.accountinggroups.findOne({name:'Delhi Debtors'});
          const cash = db.ledgers.findOne({name:'Cash'});
          const cust = db.ledgers.findOne({name:'Customer A'});
          JSON.stringify({n, agg, dup, nature: g && g.natureOfGroup, cashOpening: cash && cash.openingBalance, gstin: cust && cust.gstin,
                          groups: db.accountinggroups.countDocuments({}), ledgers: db.ledgers.countDocuments({}), cursor: db.tallysyncstate.findOne({}, {_id:0})})
        """)
        led = {a["_id"]: [round(a["dr"], 2), round(a["cr"], 2)] for a in r["agg"]}
        return r["n"], led, r
    rows = mysql("SELECT COUNT(*) FROM Vouchers")
    n = int(rows[0][0])
    led = {}
    for name, dr, cr in mysql("SELECT le.LedgerName, ROUND(SUM(le.DebitAmount),2), ROUND(SUM(le.CreditAmount),2) FROM LedgerEntries le "
                              "JOIN Vouchers v ON v.Id = le.VoucherId WHERE v.IsCancelled = 0 AND v.IsOptional = 0 GROUP BY le.LedgerName"):
        led[name] = [round(float(dr), 2), round(float(cr), 2)]
    facts = mysql("SELECT (SELECT COUNT(*) FROM FactVouchers), (SELECT COUNT(*) FROM FactLedgerEntries), "
                  "(SELECT COUNT(*) FROM LedgerEntries le JOIN Vouchers v ON v.Id=le.VoucherId WHERE v.IsCancelled=0 AND v.IsOptional=0), "
                  "(SELECT COUNT(*) FROM (SELECT TallyMasterId FROM Vouchers GROUP BY CompanyId, TallyMasterId HAVING COUNT(*)>1) d), "
                  "(SELECT NatureOfGroup FROM AccountingGroups WHERE Name='Delhi Debtors'), "
                  "(SELECT OpeningBalance FROM Ledgers WHERE Name='Cash'), (SELECT GSTIN FROM Ledgers WHERE Name='Customer A'), "
                  "(SELECT COUNT(*) FROM AccountingGroups), (SELECT COUNT(*) FROM Ledgers), "
                  "(SELECT LastAlterId FROM SyncMetadataRecords WHERE EntityType='VoucherCursor'), "
                  "(SELECT COUNT(*) FROM DeadLetters WHERE IsResolved=0), "
                  "(SELECT ROUND(SUM(Debit),2) FROM FactLedgerEntries), (SELECT ROUND(SUM(DebitTotal),2) FROM LedgerBalanceSnapshots), "
                  "(SELECT COUNT(*) FROM LedgerEntries WHERE LedgerGroup IS NULL OR LedgerGroup=''), "
                  "(SELECT COUNT(*) FROM FactLedgerEntries WHERE LedgerId='00000000-0000-0000-0000-000000000000')")[0]
    info = dict(zip(["factVouchers", "factEntries", "bookEntries", "dup", "nature", "cashOpening", "gstin", "groups", "ledgers", "cursor",
                     "deadLetters", "factDebit", "snapshotDebit", "entriesWithoutGroup", "factsWithoutLedger"], facts))
    return n, led, info


def compare(label, expect_extra=None):
    truth = tally("state")
    n, led, info = saved_state()
    check(n == truth["vouchers"]["all"], f"{label}: {n} vouchers saved, Tally has {truth['vouchers']['all']}")
    want = {k: v for k, v in truth["ledgers"].items()}
    diffs = [(k, led.get(k), want[k]) for k in want if led.get(k) != want[k]]
    extra = [k for k in led if k not in want]
    check(not diffs and not extra, f"{label}: debit/credit per ledger match Tally ({len(want)} ledgers)"
          + (f" — diffs {diffs[:4]} extra {extra[:4]}" if diffs or extra else ""))
    check(int(info["dup"]) == 0, f"{label}: no duplicate vouchers")
    return n, led, info


def main():
    print(f"=== backend: {BACKEND} ===")
    tally("reset")
    code, _ = eng("POST", "/session/login", {"identifier": "admin@demo.in", "password": "correct"})
    check(code == 200, "signed in")
    if BACKEND == "mongo":
        code, r = eng("PUT", "/config/database", {"dbType": "MongoDB", "mongoUri": MONGO_URI})
    else:
        code, r = eng("PUT", "/config/database", {"dbType": "MySQL", "server": "127.0.0.1", "port": MYSQL_PORT, "database": "acc_e2e",
                                                    "username": "root", "password": MYSQL_PASSWORD})
    check(code == 200, f"database configured ({code})")
    code, r = eng("POST", "/config/database/ensure-schema")
    check(code == 200, f"schema ensured: {str(r)[:160]}")
    code, r = eng("PUT", "/config/tally", {"host": "127.0.0.1", "xmlPort": int(os.environ["TALLY_PORT"]), "odbcPort": 9000})
    check(code == 200, "tally configured")
    eng("POST", "/tally/company", {"name": "Demo Traders Pvt Ltd"})

    # 1. Full sync of the whole books
    st = run_sync("Full")
    n1, led1, info1 = compare("after full sync")
    check(st.get("skippedCount", 0) == 0, f"no vouchers held back (skipped={st.get('skippedCount')})")
    check(str(info1.get("nature")) == "Assets", f"sub-sub-group 'Delhi Debtors' nature = {info1.get('nature')}")
    check(abs(float(info1.get("cashOpening") or 0) - 50000) < 0.01, f"Cash opening stored debit-positive: {info1.get('cashOpening')}")
    check(info1.get("gstin") == "27AAAAA0000A1Z5", f"ledger GSTIN kept: {info1.get('gstin')}")
    print("      info:", json.dumps({k: v for k, v in info1.items() if k not in ('agg',)}, default=str)[:600])
    if BACKEND == "mysql":
        check(info1["factVouchers"] == str(n1), f"fact vouchers = vouchers ({info1['factVouchers']})")
        check(info1["factEntries"] == info1["bookEntries"], f"fact ledger rows = ledger rows in the books ({info1['factEntries']} vs {info1['bookEntries']})")
        check(info1["entriesWithoutGroup"] == "0", f"every ledger line has its group ({info1['entriesWithoutGroup']} without)")
        check(info1["factsWithoutLedger"] == "0", f"every report row points at its ledger ({info1['factsWithoutLedger']} without)")
        check(info1["snapshotDebit"] == info1["factDebit"], f"monthly snapshots match facts after first sync (Dr {info1['snapshotDebit']} vs {info1['factDebit']})")

    # 2. Same full sync again: nothing may double
    run_sync("Full")
    n2, led2, info2 = compare("after second full sync")
    if BACKEND == "mysql":
        check(info2["factEntries"] == info1["factEntries"] and info2["factDebit"] == info1["factDebit"], f"facts not doubled ({info2['factEntries']}, Dr {info2['factDebit']})")
        check(info2["snapshotDebit"] == info2["factDebit"], f"monthly snapshots match facts (Dr {info2['snapshotDebit']} vs {info2['factDebit']})")

    # 3. Changes in Tally, then an Auto (= Delta) sync
    alt = tally("pick", type="Payment", index=3)
    tally("alter", masterid=alt["masterid"], factor=2)
    gone = tally("pick", type="Receipt", index=5)
    tally("delete", masterid=gone["masterid"])
    back = tally("add", date="2024-06-03", type="Payment", number=4242)
    reqs_before = tally("state")["requests"]["count"]
    run_sync("Auto")
    reqs = tally("state")["requests"]["count"] - reqs_before
    compare("after Tally changes + Auto sync")
    if BACKEND == "mongo":
        r = mongo_eval(f"JSON.stringify({{alt: db.vouchers.findOne({{TallyMasterId:'{alt['guid']}'}},{{narration:1,totalAmount:1,_id:0}}), "
                       f"gone: db.vouchers.countDocuments({{TallyMasterId:'{gone['guid']}'}}), back: db.vouchers.countDocuments({{TallyMasterId:'{back['guid']}'}})}})")
        check(r["alt"] and "(altered)" in r["alt"]["narration"], f"altered voucher updated: {r['alt']}")
        check(r["gone"] == 0, "voucher deleted in Tally is removed")
        check(r["back"] == 1, "back-dated voucher added in Tally is fetched")
    else:
        r = mysql(f"SELECT (SELECT Narration FROM Vouchers WHERE TallyMasterId='{alt['guid']}'), (SELECT COUNT(*) FROM Vouchers WHERE TallyMasterId='{gone['guid']}'), "
                  f"(SELECT COUNT(*) FROM Vouchers WHERE TallyMasterId='{back['guid']}')")[0]
        check("(altered)" in r[0], f"altered voucher updated: {r[0]}")
        check(r[1] == "0", "voucher deleted in Tally is removed")
        check(r[2] == "1", "back-dated voucher added in Tally is fetched")
    print(f"      Auto sync used {reqs} Tally requests (full sync is window by window)")

    # 4. Nothing changed: Delta does almost nothing
    reqs_before = tally("state")["requests"]["count"]
    run_sync("Delta")
    reqs = tally("state")["requests"]["count"] - reqs_before
    compare("after Delta with no changes")
    check(reqs < 15, f"Delta with no changes used {reqs} Tally requests")

    # 5. Wrong company selected → clear failure, nothing touched
    eng("POST", "/tally/company", {"name": "Some Other Company"})
    st = run_sync("Full", expect="Failed")
    check("not open in Tally" in (st.get("failureReason") or ""), f"wrong company explained: {st.get('failureReason')}")
    eng("POST", "/tally/company", {"name": "Demo Traders Pvt Ltd"})
    compare("after the refused run")

    # 6. Tally (or the VCC tunnel / network) drops out for a moment mid-sync: retried, exact
    tally("add", date="2025-02-14", type="Receipt", number=5151)
    outage_during("Full", requests=3, expect="Success", from_date="2025-01-01T00:00:00Z", to_date="2025-06-30T00:00:00Z")
    compare("after a short outage during a sync")

    # 7. A long outage: the run fails cleanly; the next run delivers everything, no duplicates
    added = tally("add", date="2025-03-03", type="Payment", number=6161)
    altered = tally("pick", type="Journal", index=2)
    tally("alter", masterid=altered["masterid"], factor=3)
    st = outage_during("Full", requests=500, expect="Failed", from_date="2025-01-01T00:00:00Z", to_date="2025-06-30T00:00:00Z")
    check("Tally" in (st.get("failureReason") or ""), f"long outage explained: {(st.get('failureReason') or '')[:160]}")
    compare_partial = saved_state()
    check(int(compare_partial[2]["dup"]) == 0, "no duplicates after the failed run")
    run_sync("Auto")
    compare("after the outage ended and an Auto sync ran")

    print(f"\n{BACKEND}: {'ALL PASSED' if not FAILS else str(len(FAILS)) + ' FAILED'}")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
