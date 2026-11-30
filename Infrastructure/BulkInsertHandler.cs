using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Acczite20.Data;
using Acczite20.Models;
using Acczite20.Models.Warehouse;
using Acczite20.Services;
using Microsoft.EntityFrameworkCore;
using MongoDB.Bson;

namespace Acczite20.Infrastructure
{
    /// <summary>
    /// Saves a batch of synced vouchers. Any earlier copy of the same Tally vouchers (same
    /// company, same Tally id) is replaced in one transaction, together with its lines and
    /// its rows in the report (fact) tables, so syncing again never duplicates anything.
    ///
    /// SQL Server and MySQL both go through EF Core with set-based deletes; in MongoDB mode
    /// the vouchers are written to MongoDB and kept in the in-memory cache for the reports.
    /// </summary>
    public class BulkInsertHandler
    {
        private readonly AppDbContext _dbContext;
        private readonly MasterDataCache _cache;
        private readonly Services.Sync.LedgerSnapshotService _snapshotService;
        private readonly MongoService _mongoService;

        public BulkInsertHandler(
            AppDbContext dbContext,
            MasterDataCache cache,
            Services.Sync.LedgerSnapshotService snapshotService,
            MongoService mongoService)
        {
            _dbContext = dbContext;
            _cache = cache;
            _snapshotService = snapshotService;
            _mongoService = mongoService;
        }

        public async Task BulkInsertVouchersAsync(List<Voucher> vouchers)
        {
            if (vouchers == null || vouchers.Count == 0) return;

            var orgId = vouchers[0].OrganizationId;
            var isMongo = string.Equals(SessionManager.Instance.SelectedDatabaseType, DatabaseSettings.MongoDb, StringComparison.OrdinalIgnoreCase);

            // The report rows need ledger and stock ids; load the lookups for this organisation
            // once per handler (each sync batch gets a fresh scope, so masters are current).
            if (_cache.LoadedFor != orgId)
                await _cache.InitializeAsync(orgId);

            if (isMongo)
            {
                await MongoUpsertVouchersAsync(vouchers);
            }

            var touched = await ReplaceInDatabaseAsync(vouchers);
            await _snapshotService.RecomputeAsync(orgId, touched);

            await Core.Events.EventBus.PublishAsync(new Core.Events.BatchSyncCompletedEvent("Vouchers", vouchers.Count));
        }

        /// <summary>Removes vouchers that were deleted in Tally. Returns how many were removed.</summary>
        public async Task<int> DeleteVouchersAsync(Guid orgId, Guid companyId, IReadOnlyCollection<string> tallyIds)
        {
            if (tallyIds.Count == 0) return 0;

            var isMongo = string.Equals(SessionManager.Instance.SelectedDatabaseType, DatabaseSettings.MongoDb, StringComparison.OrdinalIgnoreCase);
            if (isMongo)
            {
                await _mongoService.BulkDeleteDocumentsAsync("vouchers", "TallyMasterId", tallyIds);
            }

            var removed = 0;
            var touched = new HashSet<(Guid, int, int)>();
            await RunInTransactionAsync(async () =>
            {
                var oldIds = await FindExistingVoucherIdsAsync(companyId, tallyIds);
                touched = await TouchedSnapshotKeysAsync(oldIds);
                await DeleteVoucherRowsAsync(oldIds);
                removed = oldIds.Count;
            });

            await _snapshotService.RecomputeAsync(orgId, touched);
            return removed;
        }

        // ── Relational / in-memory store ───────────────────────────────────────────

        private async Task<HashSet<(Guid LedgerId, int Year, int Month)>> ReplaceInDatabaseAsync(List<Voucher> vouchers)
        {
            var touched = new HashSet<(Guid, int, int)>();

            await RunInTransactionAsync(async () =>
            {
                _dbContext.ChangeTracker.Clear();

                foreach (var group in vouchers.GroupBy(v => v.CompanyId))
                {
                    var tallyIds = group.Select(v => v.TallyMasterId).Where(id => !string.IsNullOrEmpty(id)).Distinct().ToList();
                    var oldIds = await FindExistingVoucherIdsAsync(group.Key, tallyIds);
                    touched.UnionWith(await TouchedSnapshotKeysAsync(oldIds));
                    await DeleteVoucherRowsAsync(oldIds);
                }

                var facts = BuildFacts(vouchers);
                foreach (var e in facts.Entries)
                    touched.Add((e.LedgerId, e.VoucherDate.Year, e.VoucherDate.Month));

                // Insert the voucher graph without its navigation stubs: the parser's
                // VoucherType { Name } is a lookup hint, not a new row.
                var detached = vouchers.Select(v => (v, v.VoucherType, v.Company)).ToList();
                foreach (var v in vouchers)
                {
                    v.VoucherType = null!;
                    v.Company = null!;
                }

                try
                {
                    _dbContext.ChangeTracker.AutoDetectChangesEnabled = false;
                    _dbContext.Vouchers.AddRange(vouchers);
                    _dbContext.FactVouchers.AddRange(facts.Vouchers);
                    _dbContext.FactLedgerEntries.AddRange(facts.Entries);
                    _dbContext.FactInventoryMovements.AddRange(facts.Movements);
                    _dbContext.FactNarrations.AddRange(facts.Narrations);
                    await _dbContext.SaveChangesAsync();
                }
                finally
                {
                    _dbContext.ChangeTracker.AutoDetectChangesEnabled = true;
                    _dbContext.ChangeTracker.Clear();
                    foreach (var (v, type, company) in detached)
                    {
                        v.VoucherType = type!;
                        v.Company = company!;
                    }
                }
            });

            touched.RemoveWhere(k => k.Item1 == Guid.Empty);
            return touched;
        }

        /// <summary>
        /// Runs the work in one transaction (inside EF's retry strategy, which owns retries for
        /// SQL Server and MySQL). The in-memory store has no transactions; it just runs.
        /// </summary>
        private async Task RunInTransactionAsync(Func<Task> work)
        {
            if (!_dbContext.Database.IsRelational())
            {
                await work();
                return;
            }

            var strategy = _dbContext.Database.CreateExecutionStrategy();
            await strategy.ExecuteAsync(async () =>
            {
                _dbContext.ChangeTracker.Clear();
                await using var transaction = await _dbContext.Database.BeginTransactionAsync();
                await work();
                await transaction.CommitAsync();
            });
        }

        private async Task<List<Guid>> FindExistingVoucherIdsAsync(Guid companyId, IReadOnlyCollection<string> tallyIds)
        {
            var ids = new List<Guid>();
            foreach (var chunk in tallyIds.Chunk(500))
            {
                var list = chunk.ToList();
                ids.AddRange(await _dbContext.Vouchers.IgnoreQueryFilters()
                    .Where(v => v.CompanyId == companyId && list.Contains(v.TallyMasterId))
                    .Select(v => v.Id)
                    .ToListAsync());
            }
            return ids;
        }

        private async Task<HashSet<(Guid LedgerId, int Year, int Month)>> TouchedSnapshotKeysAsync(List<Guid> voucherIds)
        {
            var keys = new HashSet<(Guid, int, int)>();
            foreach (var chunk in voucherIds.Chunk(500))
            {
                var list = chunk.ToList();
                var rows = await _dbContext.FactLedgerEntries.IgnoreQueryFilters()
                    .Where(f => list.Contains(f.VoucherId))
                    .Select(f => new { f.LedgerId, f.VoucherDate })
                    .Distinct()
                    .ToListAsync();
                foreach (var r in rows) keys.Add((r.LedgerId, r.VoucherDate.Year, r.VoucherDate.Month));
            }
            return keys;
        }

        private async Task DeleteVoucherRowsAsync(List<Guid> voucherIds)
        {
            if (voucherIds.Count == 0) return;
            var relational = _dbContext.Database.IsRelational();

            foreach (var chunk in voucherIds.Chunk(500))
            {
                var ids = chunk.ToList();
                if (relational)
                {
                    await _dbContext.GstBreakdowns.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ExecuteDeleteAsync();
                    await _dbContext.BillAllocations.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ExecuteDeleteAsync();
                    await _dbContext.InventoryAllocations.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ExecuteDeleteAsync();
                    await _dbContext.LedgerEntries.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ExecuteDeleteAsync();
                    await _dbContext.FactLedgerEntries.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ExecuteDeleteAsync();
                    await _dbContext.FactInventoryMovements.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ExecuteDeleteAsync();
                    await _dbContext.FactNarrations.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ExecuteDeleteAsync();
                    await _dbContext.FactTaxEntries.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ExecuteDeleteAsync();
                    await _dbContext.FactVouchers.IgnoreQueryFilters().Where(x => ids.Contains(x.Id)).ExecuteDeleteAsync();
                    await _dbContext.Vouchers.IgnoreQueryFilters().Where(x => ids.Contains(x.Id)).ExecuteDeleteAsync();
                }
                else
                {
                    _dbContext.GstBreakdowns.RemoveRange(await _dbContext.GstBreakdowns.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ToListAsync());
                    _dbContext.BillAllocations.RemoveRange(await _dbContext.BillAllocations.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ToListAsync());
                    _dbContext.InventoryAllocations.RemoveRange(await _dbContext.InventoryAllocations.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ToListAsync());
                    _dbContext.LedgerEntries.RemoveRange(await _dbContext.LedgerEntries.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ToListAsync());
                    _dbContext.FactLedgerEntries.RemoveRange(await _dbContext.FactLedgerEntries.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ToListAsync());
                    _dbContext.FactInventoryMovements.RemoveRange(await _dbContext.FactInventoryMovements.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ToListAsync());
                    _dbContext.FactNarrations.RemoveRange(await _dbContext.FactNarrations.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ToListAsync());
                    _dbContext.FactTaxEntries.RemoveRange(await _dbContext.FactTaxEntries.IgnoreQueryFilters().Where(x => ids.Contains(x.VoucherId)).ToListAsync());
                    _dbContext.FactVouchers.RemoveRange(await _dbContext.FactVouchers.IgnoreQueryFilters().Where(x => ids.Contains(x.Id)).ToListAsync());
                    _dbContext.Vouchers.RemoveRange(await _dbContext.Vouchers.IgnoreQueryFilters().Where(x => ids.Contains(x.Id)).ToListAsync());
                    await _dbContext.SaveChangesAsync();
                    _dbContext.ChangeTracker.Clear();
                }
            }
        }

        private sealed record FactSet(
            List<FactVoucher> Vouchers,
            List<FactLedgerEntry> Entries,
            List<FactInventoryMovement> Movements,
            List<FactNarration> Narrations);

        /// <summary>
        /// Report rows for the vouchers. A fact voucher shares its voucher's Id, so its rows can
        /// always be found and replaced. Optional and cancelled vouchers are not in the books,
        /// so they get no ledger or stock rows.
        /// </summary>
        private FactSet BuildFacts(List<Voucher> vouchers)
        {
            var now = DateTimeOffset.UtcNow;
            var factVouchers = new List<FactVoucher>();
            var entries = new List<FactLedgerEntry>();
            var movements = new List<FactInventoryMovement>();
            var narrations = new List<FactNarration>();

            foreach (var v in vouchers)
            {
                factVouchers.Add(new FactVoucher
                {
                    Id = v.Id,
                    OrganizationId = v.OrganizationId,
                    CompanyId = v.CompanyId,
                    VoucherNumber = v.VoucherNumber ?? string.Empty,
                    VoucherTypeId = v.VoucherTypeId,
                    VoucherDate = v.VoucherDate,
                    TotalAmount = v.TotalAmount,
                    TallyMasterId = v.TallyMasterId ?? string.Empty,
                    AlterId = v.AlterId,
                    IsCancelled = v.IsCancelled,
                    IsOptional = v.IsOptional,
                    CreatedAt = now,
                    UpdatedAt = now
                });

                if (!string.IsNullOrWhiteSpace(v.Narration))
                {
                    narrations.Add(new FactNarration
                    {
                        Id = Guid.NewGuid(),
                        OrganizationId = v.OrganizationId,
                        VoucherId = v.Id,
                        Narration = v.Narration,
                        CreatedAt = now,
                        UpdatedAt = now
                    });
                }

                if (v.IsCancelled || v.IsOptional) continue;

                foreach (var le in v.LedgerEntries ?? Enumerable.Empty<LedgerEntry>())
                {
                    entries.Add(new FactLedgerEntry
                    {
                        Id = Guid.NewGuid(),
                        OrganizationId = v.OrganizationId,
                        VoucherId = v.Id,
                        LedgerId = _cache.GetLedgerId(le.LedgerName),
                        Debit = le.DebitAmount,
                        Credit = le.CreditAmount,
                        VoucherDate = v.VoucherDate,
                        CreatedAt = now,
                        UpdatedAt = now
                    });
                }

                foreach (var ia in v.InventoryAllocations ?? Enumerable.Empty<InventoryAllocation>())
                {
                    movements.Add(new FactInventoryMovement
                    {
                        Id = Guid.NewGuid(),
                        OrganizationId = v.OrganizationId,
                        VoucherId = v.Id,
                        StockItemId = _cache.GetStockItemId(ia.StockItemName),
                        Quantity = ia.BilledQuantity != 0 ? ia.BilledQuantity : ia.ActualQuantity,
                        Rate = ia.Rate,
                        Amount = ia.Amount,
                        VoucherDate = v.VoucherDate,
                        CreatedAt = now,
                        UpdatedAt = now
                    });
                }
            }

            return new FactSet(factVouchers, entries, movements, narrations);
        }

        // ── MongoDB ────────────────────────────────────────────────────────────────

        private async Task MongoUpsertVouchersAsync(List<Voucher> vouchers)
        {
            var docs = vouchers.Select(ToMongoDocument).ToList();
            await _mongoService.BulkUpsertDocumentsAsync("vouchers", docs, "TallyMasterId");
        }

        /// <summary>
        /// One voucher document, in the shape the explorers and dashboard read:
        /// allLedgerEntries[].amount follows Tally's sign (negative = debit), and debit/credit
        /// are given separately too. "date" is a date; "voucherDate" is yyyy-MM-dd text.
        /// </summary>
        public static BsonDocument ToMongoDocument(Voucher v)
        {
            var entries = v.LedgerEntries?.ToList() ?? new List<LedgerEntry>();
            var party = entries.FirstOrDefault(e => e.IsPartyLedger)?.LedgerName ?? string.Empty;
            var typeName = v.VoucherType?.Name ?? string.Empty;

            return new BsonDocument
            {
                { "TallyMasterId", v.TallyMasterId ?? string.Empty },
                { "companyId", v.CompanyId.ToString() },
                { "voucherNumber", v.VoucherNumber ?? string.Empty },
                { "voucherNo", v.VoucherNumber ?? string.Empty },
                { "voucherTypeName", typeName },
                { "type", typeName },
                { "date", v.VoucherDate.UtcDateTime },
                { "voucherDate", v.VoucherDate.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture) },
                { "reference", v.ReferenceNumber ?? string.Empty },
                { "narration", v.Narration ?? string.Empty },
                { "totalAmount", (double)v.TotalAmount },
                { "partyLedgerName", party },
                { "isCancelled", v.IsCancelled },
                { "isOptional", v.IsOptional },
                { "alterId", v.TallyAlterId },
                { "allLedgerEntries", new BsonArray(entries.Select(e => new BsonDocument
                    {
                        { "ledgerName", e.LedgerName ?? string.Empty },
                        { "ledgerGroup", e.LedgerGroup ?? string.Empty },
                        { "amount", (double)(e.CreditAmount - e.DebitAmount) },
                        { "debit", (double)e.DebitAmount },
                        { "credit", (double)e.CreditAmount },
                        { "isParty", e.IsPartyLedger }
                    })) },
                { "allInventoryEntries", new BsonArray((v.InventoryAllocations ?? new List<InventoryAllocation>()).Select(i => new BsonDocument
                    {
                        { "stockItemName", i.StockItemName ?? string.Empty },
                        { "actualQty", (double)i.ActualQuantity },
                        { "billedQty", (double)i.BilledQuantity },
                        { "rate", (double)i.Rate },
                        { "amount", (double)i.Amount }
                    })) },
                { "billAllocations", new BsonArray((v.BillAllocations ?? new List<BillAllocation>()).Select(b => new BsonDocument
                    {
                        { "billName", b.BillName ?? string.Empty },
                        { "billType", b.BillType ?? string.Empty },
                        { "amount", (double)b.Amount }
                    })) },
                { "gstEntries", new BsonArray((v.GstBreakdowns ?? new List<GstBreakdown>()).Select(g => new BsonDocument
                    {
                        { "taxType", g.TaxType ?? string.Empty },
                        { "rate", (double)g.TaxRate },
                        { "assessableValue", (double)g.AssessableValue },
                        { "amount", (double)g.TaxAmount }
                    })) },
                { "syncRunId", v.SyncRunId?.ToString() ?? string.Empty }
            };
        }
    }
}
