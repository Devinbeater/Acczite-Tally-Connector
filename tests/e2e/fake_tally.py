#!/usr/bin/env python3
"""Fake TallyPrime XML server for end-to-end sync tests.

Mimics what the connector relies on: TDL collections (TYPE Company / Group / Ledger /
VoucherType / Unit / Godown / StockGroup / StockItem / CostCategory / CostCentre / Voucher),
FETCH lists (only fetched fields are returned), SYSTEM Formulae filters for date, exact
MASTERID lists and AlterID ranges, the default SVFROMDATE..SVTODATE period for vouchers,
LINEERROR for an unknown company, Tally quirks (&#4; Primary, padded numbers,
item-invoice sales whose sales ledger sits under ALLINVENTORYENTRIES.ACCOUNTINGALLOCATIONS).

Control (JSON over POST /__control): {"op": "alter"|"delete"|"add"|"pick"|"outage"|"state"|"reset", ...}
"outage" {"requests": N} drops the next N Tally requests without an answer.
"""
import datetime as dt
import json
import random
import re
import sys
import threading
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from xml.sax.saxutils import escape

COMPANY = "Demo Traders Pvt Ltd"
COMPANY_GUID = "a1b2c3d4-0000-4000-8000-00000000c0de"
BOOKS_FROM = dt.date(2024, 4, 1)
LOCK = threading.RLock()
REQUESTS = {"count": 0, "by_id": {}}
OUTAGE = {"left": 0, "dropped": 0}  # Tally requests to drop (connection closed, no answer)

# ── Masters ──────────────────────────────────────────────────────────────────
# name -> (parent, is_revenue, is_deemed_positive, affects_gp)
GROUPS = {
    "Capital Account": ("", False, False, False), "Loans (Liability)": ("", False, False, False),
    "Current Liabilities": ("", False, False, False), "Fixed Assets": ("", False, True, False),
    "Investments": ("", False, True, False), "Current Assets": ("", False, True, False),
    "Branch / Divisions": ("", False, False, False), "Misc. Expenses (ASSET)": ("", False, True, False),
    "Suspense A/c": ("", False, False, False), "Sales Accounts": ("", True, False, True),
    "Purchase Accounts": ("", True, True, True), "Direct Incomes": ("", True, False, True),
    "Indirect Incomes": ("", True, False, False), "Direct Expenses": ("", True, True, True),
    "Indirect Expenses": ("", True, True, False),
    "Bank Accounts": ("Current Assets", False, True, False), "Cash-in-Hand": ("Current Assets", False, True, False),
    "Sundry Debtors": ("Current Assets", False, True, False), "Stock-in-Hand": ("Current Assets", False, True, False),
    "Deposits (Asset)": ("Current Assets", False, True, False), "Loans & Advances (Asset)": ("Current Assets", False, True, False),
    "Duties & Taxes": ("Current Liabilities", False, False, False), "Provisions": ("Current Liabilities", False, False, False),
    "Sundry Creditors": ("Current Liabilities", False, False, False), "Reserves & Surplus": ("Capital Account", False, False, False),
    "Secured Loans": ("Loans (Liability)", False, False, False), "Unsecured Loans": ("Loans (Liability)", False, False, False),
    "Bank OD A/c": ("Loans (Liability)", False, False, False),
    "Delhi Debtors": ("Sundry Debtors", False, True, False),  # a sub-sub-group
}
# name -> (group, opening Tally-signed: negative = Dr, gstin)
LEDGERS = {
    "Cash": ("Cash-in-Hand", -50000.00, ""),
    "HDFC Current A/c": ("Bank Accounts", -250000.00, ""),
    "Capital": ("Capital Account", 300000.00, ""),
    "Sales": ("Sales Accounts", 0, ""),
    "Purchase": ("Purchase Accounts", 0, ""),
    "CGST": ("Duties & Taxes", 0, ""), "SGST": ("Duties & Taxes", 0, ""),
    "Customer A": ("Sundry Debtors", 0, "27AAAAA0000A1Z5"),
    "Customer B": ("Delhi Debtors", 0, "07BBBBB0000B1Z5"),
    "Supplier X": ("Sundry Creditors", 0, "27CCCCC0000C1Z5"),
    "Insurance Expense": ("Indirect Expenses", 0, ""), "Rent": ("Indirect Expenses", 0, ""),
    "Salary": ("Indirect Expenses", 0, ""),
}
VOUCHER_TYPES = ["Sales", "Purchase", "Payment", "Receipt", "Journal", "Contra", "Stock Journal",
                 "Credit Note", "Debit Note", "Delivery Note", "Receipt Note", "Physical Stock", "Memorandum"]
UNITS = ["Nos", "Kgs"]
GODOWNS = ["Main Location"]
STOCK_GROUPS = ["Finished Goods"]
STOCK_ITEMS = {"Widget": ("Finished Goods", "Nos"), "Gadget": ("Finished Goods", "Nos")}

STATE = {"alter": 0, "next_master": 1000, "vouchers": {}, "masters_alter": 0}


def next_alter():
    STATE["alter"] += 1
    return STATE["alter"]


def make_voucher(kind, date, n):
    """A voucher as a dict. Ledger amounts are Tally-signed (negative = debit)."""
    mid = STATE["next_master"]
    STATE["next_master"] += 1
    amt = round(random.Random(mid).uniform(500, 50000), 2)
    v = {"masterid": mid, "alterid": next_alter(), "date": date, "number": str(n), "type": kind,
         "guid": f"{COMPANY_GUID}-{mid:08x}", "narration": f"{kind} {n}", "cancelled": False,
         "optional": False, "party": "", "ledgers": [], "inventory": [], "invoice_mode": False}
    if kind == "Payment":
        exp = ["Insurance Expense", "Rent", "Salary"][mid % 3]
        v["ledgers"] = [(exp, -amt, False, []), ("HDFC Current A/c", amt, False, [])]
    elif kind == "Receipt":
        cust = ["Customer A", "Customer B"][mid % 2]
        v["party"] = cust
        v["ledgers"] = [("HDFC Current A/c", -amt, False, []), (cust, amt, True, [("New Ref", f"INV-{mid}", amt)])]
    elif kind == "Sales":  # item invoice: sales ledger under the inventory line
        cust = ["Customer A", "Customer B"][mid % 2]
        qty = (mid % 9) + 1
        rate = 120.0
        taxable = round(qty * rate, 2)
        tax = round(taxable * 0.09, 2)
        v["party"] = cust
        v["invoice_mode"] = True
        v["ledgers"] = [(cust, -(taxable + 2 * tax), True, [("New Ref", f"S-{mid}", taxable + 2 * tax)]),
                        ("CGST", tax, False, []), ("SGST", tax, False, [])]
        v["inventory"] = [{"item": "Widget", "qty": qty, "rate": rate, "amount": taxable, "alloc": ("Sales", taxable)}]
    elif kind == "Purchase":  # accounting invoice: stock nested under the purchase ledger
        qty = (mid % 5) + 1
        rate = 80.0
        taxable = round(qty * rate, 2)
        v["party"] = "Supplier X"
        v["ledgers"] = [("Purchase", -taxable, False, []), ("Supplier X", taxable, True, [("New Ref", f"P-{mid}", taxable)])]
        v["nested_inventory"] = {"Purchase": [{"item": "Gadget", "qty": qty, "rate": rate, "amount": taxable}]}
    elif kind == "Journal":
        v["ledgers"] = [("Rent", -amt, False, []), ("Cash", amt, False, [])]
    elif kind == "Contra":
        v["ledgers"] = [("Cash", -amt, False, []), ("HDFC Current A/c", amt, False, [])]
    elif kind == "Stock Journal":  # inventory only: no ledger lines
        v["inventory"] = [{"item": "Widget", "qty": 2, "rate": 100.0, "amount": 200.0, "alloc": None},
                          {"item": "Widget", "qty": 2, "rate": 100.0, "amount": 200.0, "alloc": None}]
    return v


def seed():
    rng = random.Random(42)
    STATE["vouchers"].clear()
    STATE["alter"] = 0
    STATE["next_master"] = 1000
    for _ in GROUPS: next_alter()
    for _ in LEDGERS: next_alter()
    STATE["masters_alter"] = STATE["alter"]
    counters = {}
    day = BOOKS_FROM
    end = dt.date(2026, 11, 30)
    while day <= end:
        k = 0
        if day.day % 5 == 0: k = rng.randint(1, 3)
        if day == dt.date(2025, 3, 31): k = 140           # year-end rush: dense day
        for i in range(k):
            kind = ["Sales", "Receipt", "Payment", "Purchase", "Journal", "Contra", "Sales", "Sales"][(day.toordinal() + i) % 8]
            counters[kind] = counters.get(kind, 0) + 1
            v = make_voucher(kind, day, counters[kind])
            STATE["vouchers"][v["masterid"]] = v
        day += dt.timedelta(days=1)
    # Same number, different types, same day (must both survive)
    for kind in ("Sales", "Receipt"):
        v = make_voucher(kind, dt.date(2025, 6, 7), 1)
        STATE["vouchers"][v["masterid"]] = v
    # Cancelled, optional, stock journal, future-dated
    c = make_voucher("Payment", dt.date(2025, 1, 10), 9001); c["cancelled"] = True; c["ledgers"] = []
    o = make_voucher("Journal", dt.date(2025, 1, 11), 9002); o["optional"] = True
    s = make_voucher("Stock Journal", dt.date(2025, 2, 2), 1)
    f = make_voucher("Receipt", dt.date(2026, 12, 15), 9003)
    for v in (c, o, s, f): STATE["vouchers"][v["masterid"]] = v


def fmt_amount(x):
    return f"{x:.2f}"


def tally_date(d):
    return d.strftime("%Y%m%d")


def voucher_xml(v, fetch):
    want = lambda f: any(x == f or x.startswith(f + ".") for x in fetch)
    out = [f'<VOUCHER REMOTEID="{v["guid"]}" VCHKEY="{v["guid"]}:00000008" VCHTYPE="{escape(v["type"])}" ACTION="Create" OBJVIEW="Accounting Voucher View">']
    if want("MASTERID"): out.append(f'<MASTERID TYPE="Number"> {v["masterid"]}</MASTERID>')
    if want("ALTERID"): out.append(f'<ALTERID TYPE="Number"> {v["alterid"]}</ALTERID>')
    if want("GUID"): out.append(f'<GUID TYPE="String">{v["guid"]}</GUID>')
    if want("DATE"): out.append(f'<DATE TYPE="Date">{tally_date(v["date"])}</DATE>')
    if want("VOUCHERTYPENAME"): out.append(f'<VOUCHERTYPENAME>{escape(v["type"])}</VOUCHERTYPENAME>')
    if want("VOUCHERNUMBER"): out.append(f'<VOUCHERNUMBER>{escape(v["number"])}</VOUCHERNUMBER>')
    if want("NARRATION"): out.append(f'<NARRATION>{escape(v["narration"])}</NARRATION>')
    if want("PARTYLEDGERNAME") and v["party"]: out.append(f'<PARTYLEDGERNAME>{escape(v["party"])}</PARTYLEDGERNAME>')
    if want("ISCANCELLED"): out.append(f'<ISCANCELLED>{"Yes" if v["cancelled"] else "No"}</ISCANCELLED>')
    if want("ISOPTIONAL"): out.append(f'<ISOPTIONAL>{"Yes" if v["optional"] else "No"}</ISOPTIONAL>')
    if want("ALLINVENTORYENTRIES"):
        for it in v["inventory"]:
            out.append("<ALLINVENTORYENTRIES.LIST>")
            out.append(f'<STOCKITEMNAME>{escape(it["item"])}</STOCKITEMNAME>')
            out.append(f'<RATE>{it["rate"]:.2f}/Nos</RATE><AMOUNT>{fmt_amount(it["amount"])}</AMOUNT>')
            out.append(f'<ACTUALQTY> {it["qty"]} Nos</ACTUALQTY><BILLEDQTY> {it["qty"]} Nos</BILLEDQTY>')
            if it.get("alloc"):
                name, a = it["alloc"]
                out.append(f'<ACCOUNTINGALLOCATIONS.LIST><LEDGERNAME>{escape(name)}</LEDGERNAME><ISDEEMEDPOSITIVE>No</ISDEEMEDPOSITIVE><AMOUNT>{fmt_amount(a)}</AMOUNT></ACCOUNTINGALLOCATIONS.LIST>')
            out.append("</ALLINVENTORYENTRIES.LIST>")
    if want("ALLLEDGERENTRIES"):
        nested = v.get("nested_inventory", {})
        for (name, amount, is_party, bills) in v["ledgers"]:
            out.append("<ALLLEDGERENTRIES.LIST>")
            out.append(f'<LEDGERNAME>{escape(name)}</LEDGERNAME><ISDEEMEDPOSITIVE>{"Yes" if amount < 0 else "No"}</ISDEEMEDPOSITIVE>')
            out.append(f'<ISPARTYLEDGER>{"Yes" if is_party else "No"}</ISPARTYLEDGER><AMOUNT>{fmt_amount(amount)}</AMOUNT>')
            for (btype, bname, bamt) in bills:
                out.append(f'<BILLALLOCATIONS.LIST><NAME>{escape(bname)}</NAME><BILLTYPE>{btype}</BILLTYPE><AMOUNT>{fmt_amount(-bamt if amount < 0 else bamt)}</AMOUNT></BILLALLOCATIONS.LIST>')
            for it in nested.get(name, []):
                out.append(f'<INVENTORYALLOCATIONS.LIST><STOCKITEMNAME>{escape(it["item"])}</STOCKITEMNAME><RATE>{it["rate"]:.2f}/Nos</RATE><AMOUNT>{fmt_amount(-it["amount"])}</AMOUNT><ACTUALQTY> {it["qty"]} Nos</ACTUALQTY><BILLEDQTY> {it["qty"]} Nos</BILLEDQTY></INVENTORYALLOCATIONS.LIST>')
            if name in ("CGST", "SGST"):
                out.append('<RATEDETAILS.LIST><GSTRATE> 9</GSTRATE></RATEDETAILS.LIST>')
            out.append("</ALLLEDGERENTRIES.LIST>")
    out.append("</VOUCHER>")
    return "".join(out)


def master_xml(kind, fetch):
    want = lambda f: f in fetch
    rows = []
    def mid_for(prefix, i): return 100 + i if prefix == "G" else 300 + i
    if kind == "GROUP":
        for i, (name, (parent, rev, deemed, agp)) in enumerate(GROUPS.items()):
            p = parent if parent else "&#4; Primary"
            r = [f'<GROUP NAME="{escape(name)}" RESERVEDNAME="">']
            if want("PARENT"): r.append(f'<PARENT TYPE="String">{p if not parent else escape(parent)}</PARENT>')
            if want("MASTERID"): r.append(f'<MASTERID TYPE="Number"> {10 + i}</MASTERID>')
            if want("GUID"): r.append(f'<GUID>{COMPANY_GUID}-g{i:04d}</GUID>')
            if want("ALTERID"): r.append(f'<ALTERID TYPE="Number"> {i + 1}</ALTERID>')
            if want("ISREVENUE"): r.append(f'<ISREVENUE TYPE="Logical">{"Yes" if rev else "No"}</ISREVENUE>')
            if want("ISDEEMEDPOSITIVE"): r.append(f'<ISDEEMEDPOSITIVE TYPE="Logical">{"Yes" if deemed else "No"}</ISDEEMEDPOSITIVE>')
            if want("AFFECTSGROSSPROFIT"): r.append(f'<AFFECTSGROSSPROFIT TYPE="Logical">{"Yes" if agp else "No"}</AFFECTSGROSSPROFIT>')
            r.append(f'<LANGUAGENAME.LIST><NAME.LIST TYPE="String"><NAME>{escape(name)}</NAME></NAME.LIST></LANGUAGENAME.LIST></GROUP>')
            rows.append("".join(r))
    elif kind == "LEDGER":
        for i, (name, (group, opening, gstin)) in enumerate(LEDGERS.items()):
            r = [f'<LEDGER NAME="{escape(name)}" RESERVEDNAME="">']
            if want("PARENT"): r.append(f'<PARENT TYPE="String">{escape(group)}</PARENT>')
            if want("MASTERID"): r.append(f'<MASTERID TYPE="Number"> {200 + i}</MASTERID>')
            if want("GUID"): r.append(f'<GUID>{COMPANY_GUID}-l{i:04d}</GUID>')
            if want("ALTERID"): r.append(f'<ALTERID TYPE="Number"> {50 + i}</ALTERID>')
            if want("OPENINGBALANCE"): r.append(f'<OPENINGBALANCE TYPE="Amount">{fmt_amount(opening)}</OPENINGBALANCE>')
            if want("PARTYGSTIN") and gstin: r.append(f'<PARTYGSTIN>{gstin}</PARTYGSTIN>')
            if want("ISBILLWISEON"): r.append(f'<ISBILLWISEON>{"Yes" if group in ("Sundry Debtors","Sundry Creditors","Delhi Debtors") else "No"}</ISBILLWISEON>')
            r.append("</LEDGER>")
            rows.append("".join(r))
    else:
        items = {"VOUCHERTYPE": [(n, n) for n in VOUCHER_TYPES], "UNIT": [(n, "") for n in UNITS],
                 "GODOWN": [(n, "") for n in GODOWNS], "STOCKGROUP": [(n, "") for n in STOCK_GROUPS],
                 "STOCKITEM": [(n, g) for n, (g, u) in STOCK_ITEMS.items()],
                 "COSTCATEGORY": [("Primary Cost Category", "")], "COSTCENTRE": []}[kind]
        for i, (name, parent) in enumerate(items):
            r = [f'<{kind} NAME="{escape(name)}">']
            if want("PARENT"): r.append(f'<PARENT>{escape(parent) if parent else "&#4; Primary"}</PARENT>')
            if want("MASTERID"): r.append(f'<MASTERID TYPE="Number"> {500 + i}</MASTERID>')
            if want("GUID"): r.append(f'<GUID>{COMPANY_GUID}-{kind.lower()}{i:03d}</GUID>')
            if want("ALTERID"): r.append(f'<ALTERID TYPE="Number"> {70 + i}</ALTERID>')
            if kind == "STOCKITEM" and want("BASEUNITS"): r.append(f'<BASEUNITS>{STOCK_ITEMS[name][1]}</BASEUNITS>')
            r.append(f"</{kind}>")
            rows.append("".join(r))
    return "".join(rows)


def envelope(body):
    return f'<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>1</STATUS></HEADER><BODY><DESC></DESC><DATA><COLLECTION>{body}</COLLECTION></DATA></BODY></ENVELOPE>'


def handle(xml_text):
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as e:
        return f"<RESPONSE>Invalid XML: {escape(str(e))}</RESPONSE>"
    rid = (root.findtext("HEADER/ID") or "").strip()
    rtype = (root.findtext("HEADER/TYPE") or "").strip()
    with LOCK:
        REQUESTS["count"] += 1
        REQUESTS["by_id"][rid] = REQUESTS["by_id"].get(rid, 0) + 1

    sv = {e.tag: (e.text or "").strip() for e in root.iter() if e.tag.startswith("SV")}
    company = sv.get("SVCURRENTCOMPANY")
    if company and company != COMPANY:
        return f"<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>0</STATUS></HEADER><BODY><DATA><LINEERROR>Could not find Company &apos;{escape(company)}&apos;</LINEERROR></DATA></BODY></ENVELOPE>"

    if rtype == "Data" and rid == "List of Companies":
        return envelope(f"<COMPANY NAME=\"{escape(COMPANY)}\"><NAME>{escape(COMPANY)}</NAME></COMPANY>")

    coll = root.find(".//TDL/TDLMESSAGE/COLLECTION")
    if coll is None:
        return "<RESPONSE>Unknown Request, cannot be processed</RESPONSE>"
    ctype = (coll.findtext("TYPE") or "").strip()
    fetch = [f.strip().upper() for f in (coll.findtext("FETCH") or "").split(",") if f.strip()]
    filters = [(f.text or "").strip() for f in coll.findall("FILTER")]
    formulae = {s.get("NAME"): (s.text or "").strip() for s in root.iter("SYSTEM") if s.get("TYPE") == "Formulae"}

    if ctype == "Company":
        if "AccziteBatchCounts" == rid:
            return envelope("")
        return envelope(f'<COMPANY NAME="{escape(COMPANY)}"><NAME>{escape(COMPANY)}</NAME><GUID>{COMPANY_GUID}</GUID>'
                        f'<BOOKSFROM TYPE="Date">{tally_date(BOOKS_FROM)}</BOOKSFROM>'
                        f'<ALTVCHID TYPE="Number"> {max([v["alterid"] for v in STATE["vouchers"].values()] or [0])}</ALTVCHID>'
                        f'<ALTMSTID TYPE="Number"> {STATE["masters_alter"]}</ALTMSTID></COMPANY>')
    if ctype in ("Group", "Ledger", "VoucherType", "Unit", "Godown", "StockGroup", "StockItem", "CostCategory", "CostCentre"):
        return envelope(master_xml(ctype.upper(), fetch))
    if ctype != "Voucher":
        return envelope("")

    frm = dt.datetime.strptime(sv.get("SVFROMDATE", tally_date(BOOKS_FROM)), "%Y%m%d").date()
    to = dt.datetime.strptime(sv.get("SVTODATE", "20991231"), "%Y%m%d").date()
    ids = None
    alter_above = None
    alter_at_most = None
    for f in filters:
        text = formulae.get(f, "")
        if f == "AccziteIdFilter":
            ids = {int(x) for x in re.findall(r"\$MasterID\s*=\s*(\d+)", text)}
        elif f == "AccziteAlterFilter":
            m = re.search(r"\$AlterID\s*>\s*(\d+)", text); alter_above = int(m.group(1))
        elif f == "AccziteAlterCeiling":
            m = re.search(r"\$AlterID\s*<=\s*(\d+)", text); alter_at_most = int(m.group(1))
        elif f == "AccziteDateFilter":
            if "##SVFROMDATE" not in text or "##SVTODATE" not in text:
                return "<RESPONSE>Bad date filter</RESPONSE>"
        else:
            return f"<RESPONSE>Unknown filter {escape(f)}</RESPONSE>"

    out = []
    for v in sorted(STATE["vouchers"].values(), key=lambda v: (v["date"], v["masterid"])):
        if not (frm <= v["date"] <= to):  # Tally restricts Voucher collections to the period
            continue
        if ids is not None and v["masterid"] not in ids: continue
        if alter_above is not None and not v["alterid"] > alter_above: continue
        if alter_at_most is not None and not v["alterid"] <= alter_at_most: continue
        out.append(voucher_xml(v, fetch))
    return envelope("".join(out))


def summary():
    """Ground truth for the test: per-ledger Dr/Cr of vouchers that are in the books."""
    led = {}
    count = {"all": 0, "books": 0}
    for v in STATE["vouchers"].values():
        count["all"] += 1
        if v["cancelled"] or v["optional"]: continue
        count["books"] += 1
        lines = list(v["ledgers"]) + [(it["alloc"][0], it["alloc"][1], False, []) for it in v["inventory"] if it.get("alloc")]
        for (name, amount, _, _) in lines:
            d = led.setdefault(name, [0.0, 0.0])
            if amount < 0: d[0] += -amount
            else: d[1] += amount
    return {"vouchers": count, "ledgers": {k: [round(a, 2), round(b, 2)] for k, (a, b) in led.items()},
            "alter": STATE["alter"], "requests": REQUESTS, "outage": OUTAGE}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def do_GET(self):
        body = "<RESPONSE>TallyPrime Server is Running</RESPONSE>" if self.path == "/" else json.dumps(summary())
        self._send(200, body, "text/xml" if self.path == "/" else "application/json")

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n).decode("utf-8", "replace")
        if self.path == "/__control":
            self._send(200, json.dumps(control(json.loads(raw or "{}"))), "application/json")
            return
        with LOCK:
            if OUTAGE["left"] > 0:
                OUTAGE["left"] -= 1
                OUTAGE["dropped"] += 1
                self.close_connection = True  # like a VCC tunnel or network link going away
                return
            resp = handle(raw)
        self._send(200, resp, "text/xml; charset=utf-8")

    def _send(self, code, body, ctype):
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def control(cmd):
    with LOCK:
        op = cmd.get("op")
        if op == "reset": seed(); return summary()
        if op == "state": return summary()
        if op == "outage":
            OUTAGE["left"] = int(cmd.get("requests", 0))
            return dict(OUTAGE)
        if op == "alter":
            v = STATE["vouchers"][int(cmd["masterid"])]
            factor = float(cmd.get("factor", 2))
            v["ledgers"] = [(n, round(a * factor, 2), p, b) for (n, a, p, b) in v["ledgers"]]
            v["inventory"] = [dict(it, amount=round(it["amount"] * factor, 2), alloc=(it["alloc"][0], round(it["alloc"][1] * factor, 2)) if it.get("alloc") else None) for it in v["inventory"]]
            v["narration"] += " (altered)"
            v["alterid"] = next_alter()
            return {"masterid": v["masterid"], "alterid": v["alterid"]}
        if op == "delete":
            v = STATE["vouchers"].pop(int(cmd["masterid"]))
            next_alter()
            return {"deleted": v["guid"]}
        if op == "add":
            d = dt.datetime.strptime(cmd["date"], "%Y-%m-%d").date()
            v = make_voucher(cmd.get("type", "Payment"), d, int(cmd.get("number", 7777)))
            STATE["vouchers"][v["masterid"]] = v
            return {"masterid": v["masterid"], "guid": v["guid"], "alterid": v["alterid"]}
        if op == "pick":
            vs = [v for v in STATE["vouchers"].values() if v["type"] == cmd.get("type") and not v["cancelled"]]
            vs.sort(key=lambda v: v["masterid"])
            v = vs[int(cmd.get("index", 0))]
            return {"masterid": v["masterid"], "guid": v["guid"], "date": v["date"].isoformat(), "number": v["number"]}
        return {"error": "unknown op"}


if __name__ == "__main__":
    seed()
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 19000
    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"FAKE_TALLY_READY {port} vouchers={len(STATE['vouchers'])}", flush=True)
    srv.serve_forever()
