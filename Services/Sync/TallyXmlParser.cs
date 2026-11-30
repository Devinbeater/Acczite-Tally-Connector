using System;
using System.Collections.Generic;
using System.Linq;
using System.Xml.Linq;
using Acczite20.Models;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Turns Tally voucher XML into Voucher entities.
    ///
    /// TALLY SIGN RULE: in voucher ledger lines a NEGATIVE AMOUNT IS A DEBIT and a positive
    /// amount is a credit (a Payment debits "Insurance Expense" with AMOUNT -12000.00 and
    /// credits the bank with 12000.00 — see DayBook-utf8.xml in this repo).
    ///
    /// Ledger lines come from two places, depending on how the voucher was entered:
    ///   • ALLLEDGERENTRIES.LIST — every line of an accounting-mode voucher, and the
    ///     party / tax lines of an item invoice;
    ///   • ALLINVENTORYENTRIES.LIST › ACCOUNTINGALLOCATIONS.LIST — the sales/purchase
    ///     ledger of an item invoice.
    /// <see cref="FinalizeVoucher"/> picks whichever combination balances.
    /// </summary>
    public class TallyXmlParser
    {
        public IEnumerable<XElement> ParseResponse(string xmlContent, string elementName)
        {
            var doc = TallyValue.LoadXml(xmlContent);
            return doc == null ? new List<XElement>() : doc.Descendants(elementName).ToList();
        }

        public MongoDB.Bson.BsonDocument ParseNodeToBson(XElement element)
        {
            var doc = new MongoDB.Bson.BsonDocument();
            foreach (var attr in element.Attributes())
                doc[attr.Name.LocalName] = attr.Value;
            foreach (var child in element.Elements())
                doc[child.Name.LocalName] = child.HasElements ? ParseNodeToBson(child) : child.Value;
            return doc;
        }

        /// <summary>Tally's MASTERID of a VOUCHER element (trimmed), or empty.</summary>
        public static string GetMasterId(XElement vNode)
        {
            var id = TallyValue.Get(vNode, "MASTERID");
            return id.Length > 0 ? id : string.Empty;
        }

        /// <summary>
        /// The stable key stored as Voucher.TallyMasterId: Tally's REMOTEID/GUID (unique across
        /// companies), falling back to the company-local MASTERID.
        /// </summary>
        public static string GetStableId(XElement vNode, string masterId)
        {
            var remoteId = TallyValue.Clean(vNode.Attribute("REMOTEID")?.Value);
            if (remoteId.Length > 0) return remoteId;
            var guid = TallyValue.Get(vNode, "GUID");
            if (guid.Length > 0) return guid;
            return masterId.Length > 0 ? "MID:" + masterId : string.Empty;
        }

        /// <summary>Voucher shell from the header pass (no lines yet).</summary>
        public Voucher? ParseVoucherHeader(XElement vNode, Guid orgId, Guid companyId)
        {
            var masterId = GetMasterId(vNode);
            var stableId = GetStableId(vNode, masterId);
            if (stableId.Length == 0) return null;

            var now = DateTimeOffset.UtcNow;
            var typeName = TallyValue.Get(vNode, "VOUCHERTYPENAME");
            if (typeName.Length == 0) typeName = TallyValue.Clean(vNode.Attribute("VCHTYPE")?.Value);
            if (typeName.Length == 0) typeName = "Journal";

            var date = TallyValue.Date(TallyValue.Get(vNode, "DATE"))
                       ?? TallyValue.Date(TallyValue.Get(vNode, "EFFECTIVEDATE"));
            if (date == null) return null; // a voucher without a date cannot be placed in the books

            var voucherNumber = TallyValue.Get(vNode, "VOUCHERNUMBER");
            var reference = TallyValue.Get(vNode, "REFERENCE");

            return new Voucher
            {
                Id = Guid.NewGuid(),
                OrganizationId = orgId,
                CompanyId = companyId,
                TallyMasterId = stableId,
                VoucherNumber = voucherNumber,
                ReferenceNumber = reference.Length > 0 ? reference : voucherNumber,
                Narration = TallyValue.Get(vNode, "NARRATION"),
                VoucherTypeId = Guid.Empty,
                VoucherDate = date.Value,
                TotalAmount = 0,
                IsCancelled = TallyValue.IsYes(TallyValue.Get(vNode, "ISCANCELLED")),
                IsOptional = TallyValue.IsYes(TallyValue.Get(vNode, "ISOPTIONAL")),
                AlterId = (int)Math.Min(int.MaxValue, TallyValue.Long(TallyValue.Get(vNode, "ALTERID"))),
                TallyAlterId = TallyValue.Long(TallyValue.Get(vNode, "ALTERID")),
                LastModified = now,
                CreatedAt = now,
                UpdatedAt = now,
                VoucherType = new VoucherType { Name = typeName },
                LedgerEntries = new List<LedgerEntry>(),
                InventoryAllocations = new List<InventoryAllocation>(),
                BillAllocations = new List<BillAllocation>(),
                GstBreakdowns = new List<GstBreakdown>()
            };
        }

        /// <summary>Party ledger named in the header, used to flag the party line.</summary>
        public static string GetPartyLedgerName(XElement vNode) => TallyValue.Get(vNode, "PARTYLEDGERNAME");

        /// <summary>Adds the ALLLEDGERENTRIES lines (with their bills, nested stock and GST).</summary>
        public bool MergeLedgerEntries(XElement vNode, Voucher voucher)
        {
            ApplyScalarUpdates(vNode, voucher);

            foreach (var lNode in TallyValue.Children(vNode, "ALLLEDGERENTRIES.LIST", "LEDGERENTRIES.LIST"))
            {
                var entry = BuildLedgerEntry(lNode, voucher);
                if (entry == null) continue;
                voucher.LedgerEntries.Add(entry);

                // Stock lines entered against a ledger (accounting-invoice mode)
                foreach (var iNode in TallyValue.Children(lNode, "INVENTORYALLOCATIONS.LIST"))
                    AddInventoryLine(iNode, voucher);

                foreach (var bNode in TallyValue.Children(lNode, "BILLALLOCATIONS.LIST"))
                {
                    var billName = TallyValue.Get(bNode, "NAME");
                    if (billName.Length == 0) continue;
                    voucher.BillAllocations.Add(new BillAllocation
                    {
                        Id = Guid.NewGuid(),
                        OrganizationId = voucher.OrganizationId,
                        VoucherId = voucher.Id,
                        LedgerId = Guid.Empty,
                        BillName = billName,
                        BillType = TallyValue.Get(bNode, "BILLTYPE"),
                        Amount = Math.Abs(TallyValue.Amount(TallyValue.Get(bNode, "AMOUNT")))
                    });
                }

                AddGstLine(lNode, entry, voucher);
            }
            return true;
        }

        /// <summary>
        /// Adds the ALLINVENTORYENTRIES stock lines. The ledger lines found under them
        /// (ACCOUNTINGALLOCATIONS — the sales/purchase ledger of an item invoice) are returned
        /// separately; <see cref="FinalizeVoucher"/> decides whether they belong in the voucher.
        /// </summary>
        public void MergeInventoryEntries(XElement vNode, Voucher voucher, List<LedgerEntry>? accountingAllocations = null)
        {
            ApplyScalarUpdates(vNode, voucher);

            foreach (var iNode in TallyValue.Children(vNode, "ALLINVENTORYENTRIES.LIST", "INVENTORYENTRIES.LIST",
                         "INVENTORYENTRIESIN.LIST", "INVENTORYENTRIESOUT.LIST"))
            {
                AddInventoryLine(iNode, voucher);

                if (accountingAllocations == null) continue;
                foreach (var aNode in TallyValue.Children(iNode, "ACCOUNTINGALLOCATIONS.LIST"))
                {
                    var entry = BuildLedgerEntry(aNode, voucher);
                    if (entry != null) accountingAllocations.Add(entry);
                }
            }
        }

        public void MergeInventoryEntries(XElement vNode, Voucher voucher) => MergeInventoryEntries(vNode, voucher, null);

        /// <summary>
        /// Picks the ledger lines that make the voucher balance, sets the total, and returns
        /// null when it balances or the reason when it does not.
        /// </summary>
        public string? FinalizeVoucher(Voucher voucher, IReadOnlyList<LedgerEntry> accountingAllocations, string partyLedgerName = "")
        {
            static (decimal dr, decimal cr) Totals(IEnumerable<LedgerEntry> lines) =>
                (lines.Sum(e => e.DebitAmount), lines.Sum(e => e.CreditAmount));

            var main = voucher.LedgerEntries.ToList();
            var (dr, cr) = Totals(main);

            if (accountingAllocations.Count > 0 && Math.Abs(dr - cr) > 0.01m)
            {
                var withAllocations = main.Concat(accountingAllocations).ToList();
                var (dr2, cr2) = Totals(withAllocations);
                if (Math.Abs(dr2 - cr2) <= 0.01m || Math.Abs(dr2 - cr2) < Math.Abs(dr - cr))
                {
                    foreach (var a in accountingAllocations) voucher.LedgerEntries.Add(a);
                    (dr, cr) = (dr2, cr2);
                }
            }

            if (!string.IsNullOrWhiteSpace(partyLedgerName))
            {
                foreach (var e in voucher.LedgerEntries)
                {
                    if (string.Equals(e.LedgerName, partyLedgerName, StringComparison.OrdinalIgnoreCase))
                        e.IsPartyLedger = true;
                }
            }

            voucher.TotalAmount = dr;

            // Cancelled vouchers carry no amounts; inventory-only vouchers (Stock Journal,
            // Physical Stock, non-accounting notes) have no ledger lines at all. Both are valid.
            if (voucher.IsCancelled || voucher.LedgerEntries.Count == 0) return null;

            return Math.Abs(dr - cr) <= 0.01m ? null : $"Debit {dr:0.00} and credit {cr:0.00} do not match";
        }

        /// <summary>Single-pass parse of a full VOUCHER element (header and all lines).</summary>
        public Voucher? ParseVoucherEntity(XElement vNode, Guid orgId, Guid companyId)
        {
            var voucher = ParseVoucherHeader(vNode, orgId, companyId);
            if (voucher == null) return null;
            MergeLedgerEntries(vNode, voucher);
            var allocations = new List<LedgerEntry>();
            MergeInventoryEntries(vNode, voucher, allocations);
            return FinalizeVoucher(voucher, allocations, GetPartyLedgerName(vNode)) == null ? voucher : null;
        }

        /// <summary>Kept for older callers: ledger + inventory + balance check in one call.</summary>
        public bool MergeVoucherDetail(XElement vNode, Voucher voucher)
        {
            MergeLedgerEntries(vNode, voucher);
            var allocations = new List<LedgerEntry>();
            MergeInventoryEntries(vNode, voucher, allocations);
            return FinalizeVoucher(voucher, allocations, GetPartyLedgerName(vNode)) == null;
        }

        // ── helpers ────────────────────────────────────────────────────────────────

        private static void ApplyScalarUpdates(XElement vNode, Voucher voucher)
        {
            var cancelled = TallyValue.Get(vNode, "ISCANCELLED");
            if (cancelled.Length > 0) voucher.IsCancelled = TallyValue.IsYes(cancelled);

            var optional = TallyValue.Get(vNode, "ISOPTIONAL");
            if (optional.Length > 0) voucher.IsOptional = TallyValue.IsYes(optional);
        }

        private static LedgerEntry? BuildLedgerEntry(XElement lNode, Voucher voucher)
        {
            var ledgerName = TallyValue.Get(lNode, "LEDGERNAME");
            if (ledgerName.Length == 0) return null;

            var amount = TallyValue.Amount(TallyValue.Get(lNode, "AMOUNT"));
            return new LedgerEntry
            {
                Id = Guid.NewGuid(),
                OrganizationId = voucher.OrganizationId,
                VoucherId = voucher.Id,
                LedgerName = ledgerName,
                // Negative = debit, positive = credit (Tally's rule, see class comment).
                DebitAmount = amount < 0 ? -amount : 0m,
                CreditAmount = amount > 0 ? amount : 0m,
                IsPartyLedger = TallyValue.IsYes(TallyValue.Get(lNode, "ISPARTYLEDGER"))
            };
        }

        private static void AddInventoryLine(XElement iNode, Voucher voucher)
        {
            var stockItem = TallyValue.Get(iNode, "STOCKITEMNAME");
            if (stockItem.Length == 0) return;

            voucher.InventoryAllocations.Add(new InventoryAllocation
            {
                Id = Guid.NewGuid(),
                OrganizationId = voucher.OrganizationId,
                VoucherId = voucher.Id,
                StockItemName = stockItem,
                ActualQuantity = TallyValue.Quantity(TallyValue.Get(iNode, "ACTUALQTY")),
                BilledQuantity = TallyValue.Quantity(TallyValue.Get(iNode, "BILLEDQTY")),
                Rate = TallyValue.Rate(TallyValue.Get(iNode, "RATE")),
                Amount = Math.Abs(TallyValue.Amount(TallyValue.Get(iNode, "AMOUNT")))
            });
        }

        private static readonly string[] GstMarkers = { "IGST", "CGST", "SGST", "UTGST", "GST", "CESS" };

        private static void AddGstLine(XElement lNode, LedgerEntry entry, Voucher voucher)
        {
            var name = entry.LedgerName;
            var marker = GstMarkers.FirstOrDefault(m => name.Contains(m, StringComparison.OrdinalIgnoreCase));
            if (marker == null) return;

            // One row per tax ledger line. Rate and assessable value come from the first
            // tax-detail block when Tally sends one; the amount is the line's own amount.
            var detail = lNode.Descendants().FirstOrDefault(x =>
                x.Name.LocalName.Equals("TAXCLASSIFICATIONDETAILS.LIST", StringComparison.OrdinalIgnoreCase) ||
                x.Name.LocalName.Equals("RATEDETAILS.LIST", StringComparison.OrdinalIgnoreCase));

            var rateText = detail == null ? string.Empty : TallyValue.Get(detail, "TAXRATE");
            if (rateText.Length == 0 && detail != null) rateText = TallyValue.Get(detail, "GSTRATE");

            voucher.GstBreakdowns.Add(new GstBreakdown
            {
                Id = Guid.NewGuid(),
                OrganizationId = voucher.OrganizationId,
                VoucherId = voucher.Id,
                TaxType = marker == "GST" || marker == "CESS" ? name : marker,
                AssessableValue = detail == null ? 0m : Math.Abs(TallyValue.Amount(TallyValue.Get(detail, "ASSESSABLEVALUE"))),
                TaxRate = TallyValue.Amount(rateText),
                TaxAmount = entry.DebitAmount > 0 ? entry.DebitAmount : entry.CreditAmount
            });
        }
    }
}
