using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Acczite20.Data;
using Acczite20.Models;
using Microsoft.EntityFrameworkCore;
using MongoDB.Bson;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Saves masters. An incoming master updates the existing row with the same Tally id
    /// (or, for rows saved before ids were stored, the same name); only the fields that come
    /// from Tally are copied, so the row's own id and creation time are kept. Masters that are
    /// no longer in Tally are marked IsPresentInTally = false, not deleted: old vouchers still
    /// point at them.
    /// </summary>
    public class MasterRepository : IMasterRepository
    {
        private readonly AppDbContext _context;
        private readonly IMongoProjector _projector;

        public MasterRepository(AppDbContext context, IMongoProjector projector)
        {
            _context = context;
            _projector = projector;
        }

        public Task UpsertGroupsAsync(Guid orgId, IEnumerable<AccountingGroup> groups, CancellationToken ct) =>
            UpsertInternalAsync(orgId, groups, _context.AccountingGroups, "accountinggroups", g => g.TallyMasterId, g => g.Name, (e, n) =>
            {
                e.Name = n.Name; e.Parent = n.Parent; e.NatureOfGroup = n.NatureOfGroup; e.IsPrimary = n.IsPrimary;
                e.AffectsGrossProfit = n.AffectsGrossProfit; e.IsAddable = n.IsAddable; e.TallyMasterId = n.TallyMasterId;
            }, ct);

        public Task UpsertLedgersAsync(Guid orgId, IEnumerable<Ledger> ledgers, CancellationToken ct) =>
            UpsertInternalAsync(orgId, ledgers, _context.Ledgers, "ledgers", l => l.TallyMasterId, l => l.Name, (e, n) =>
            {
                e.Name = n.Name; e.ParentGroup = n.ParentGroup; e.OpeningBalance = n.OpeningBalance; e.TallyMasterId = n.TallyMasterId;
                e.MailingName = n.MailingName; e.Email = n.Email; e.PAN = n.PAN; e.GSTIN = n.GSTIN;
                e.GSTRegistrationType = n.GSTRegistrationType; e.State = n.State; e.IsBillWise = n.IsBillWise;
            }, ct);

        public Task UpsertVoucherTypesAsync(Guid orgId, IEnumerable<VoucherType> types, CancellationToken ct) =>
            UpsertInternalAsync(orgId, types, _context.VoucherTypes, "vouchertypes", t => t.TallyMasterId, t => t.Name, (e, n) =>
            {
                e.Name = n.Name; e.Category = n.Category; e.TallyMasterId = n.TallyMasterId;
            }, ct);

        public Task UpsertUnitsAsync(Guid orgId, IEnumerable<Unit> units, CancellationToken ct) =>
            UpsertInternalAsync(orgId, units, _context.Units, "units", u => u.TallyMasterId, u => u.Name, (e, n) =>
            {
                e.Name = n.Name; e.TallyMasterId = n.TallyMasterId;
            }, ct);

        public Task UpsertGodownsAsync(Guid orgId, IEnumerable<Godown> godowns, CancellationToken ct) =>
            UpsertInternalAsync(orgId, godowns, _context.Godowns, "godowns", g => g.TallyMasterId, g => g.Name, (e, n) =>
            {
                e.Name = n.Name; e.Parent = n.Parent; e.TallyMasterId = n.TallyMasterId;
            }, ct);

        public Task UpsertStockGroupsAsync(Guid orgId, IEnumerable<StockGroup> groups, CancellationToken ct) =>
            UpsertInternalAsync(orgId, groups, _context.StockGroups, "stockgroups", g => g.TallyMasterId, g => g.Name, (e, n) =>
            {
                e.Name = n.Name; e.Parent = n.Parent; e.TallyMasterId = n.TallyMasterId;
            }, ct);

        public Task UpsertStockItemsAsync(Guid orgId, IEnumerable<StockItem> items, CancellationToken ct) =>
            UpsertInternalAsync(orgId, items, _context.StockItems, "stockitems", i => i.TallyMasterId, i => i.Name, (e, n) =>
            {
                e.Name = n.Name; e.StockGroup = n.StockGroup; e.BaseUnit = n.BaseUnit; e.OpeningBalance = n.OpeningBalance;
                e.TallyMasterId = n.TallyMasterId;
            }, ct);

        public Task UpsertCostCategoriesAsync(Guid orgId, IEnumerable<CostCategory> categories, CancellationToken ct) =>
            UpsertInternalAsync(orgId, categories, _context.CostCategories, "costcategories", c => c.TallyMasterId, c => c.Name, (e, n) =>
            {
                e.Name = n.Name; e.TallyMasterId = n.TallyMasterId;
            }, ct);

        public Task UpsertCostCentresAsync(Guid orgId, IEnumerable<CostCentre> centres, CancellationToken ct) =>
            UpsertInternalAsync(orgId, centres, _context.CostCentres, "costcentres", c => c.TallyMasterId, c => c.Name, (e, n) =>
            {
                e.Name = n.Name; e.CategoryName = n.CategoryName; e.TallyMasterId = n.TallyMasterId;
            }, ct);

        // --- Metadata Helpers ---
        public async Task<HashSet<string>> GetAccountingGroupNamesAsync(Guid orgId)
        {
            var names = await _context.AccountingGroups.IgnoreQueryFilters()
                .Where(g => g.OrganizationId == orgId && !g.IsDeleted)
                .Select(g => g.Name)
                .ToListAsync();
            return new HashSet<string>(names, StringComparer.OrdinalIgnoreCase);
        }

        public async Task<HashSet<string>> GetUnitNamesAsync(Guid orgId)
        {
            var names = await _context.Units.IgnoreQueryFilters()
                .Where(u => u.OrganizationId == orgId && !u.IsDeleted)
                .Select(u => u.Name)
                .ToListAsync();
            return new HashSet<string>(names, StringComparer.OrdinalIgnoreCase);
        }

        public async Task<HashSet<string>> GetStockGroupNamesAsync(Guid orgId)
        {
            var names = await _context.StockGroups.IgnoreQueryFilters()
                .Where(g => g.OrganizationId == orgId && !g.IsDeleted)
                .Select(g => g.Name)
                .ToListAsync();
            return new HashSet<string>(names, StringComparer.OrdinalIgnoreCase);
        }

        // --- Core upsert ---
        private async Task UpsertInternalAsync<T>(
            Guid orgId,
            IEnumerable<T> incoming,
            DbSet<T> dbSet,
            string mongoCollection,
            Func<T, string?> tallyId,
            Func<T, string> name,
            Action<T, T> copyFromTally,
            CancellationToken ct) where T : BaseEntity
        {
            var list = incoming.ToList();
            if (list.Count == 0) return;

            var existing = await dbSet.IgnoreQueryFilters().Where(x => x.OrganizationId == orgId).ToListAsync(ct);
            var byTallyId = new Dictionary<string, T>(StringComparer.OrdinalIgnoreCase);
            var byName = new Dictionary<string, T>(StringComparer.OrdinalIgnoreCase);
            foreach (var row in existing.OrderByDescending(r => r.UpdatedAt))
            {
                var id = tallyId(row);
                if (!string.IsNullOrWhiteSpace(id)) byTallyId.TryAdd(id, row);
                var n = name(row);
                if (!string.IsNullOrWhiteSpace(n)) byName.TryAdd(n, row);
            }

            var now = DateTimeOffset.UtcNow;
            var seen = new HashSet<T>();
            var saved = new List<T>(list.Count);

            foreach (var item in list)
            {
                var id = tallyId(item);
                T? row = null;
                if (!string.IsNullOrWhiteSpace(id)) byTallyId.TryGetValue(id, out row);
                if (row == null) byName.TryGetValue(name(item), out row);

                if (row != null && seen.Contains(row)) continue; // the same master twice in one list

                if (row == null)
                {
                    item.Id = Guid.NewGuid();
                    item.OrganizationId = orgId;
                    item.CreatedAt = now;
                    item.UpdatedAt = now;
                    item.IsActive = true;
                    item.IsDeleted = false;
                    item.IsPresentInTally = true;
                    dbSet.Add(item);
                    row = item;
                }
                else
                {
                    copyFromTally(row, item);
                    row.TallyAlterId = item.TallyAlterId;
                    row.IsDeleted = false;
                    row.IsPresentInTally = true;
                    row.UpdatedAt = now;
                }

                seen.Add(row);
                saved.Add(row);
                if (!string.IsNullOrWhiteSpace(id)) byTallyId[id] = row;
            }

            // Masters that Tally no longer has: keep them (vouchers point at them) but mark them.
            foreach (var row in existing.Where(r => !seen.Contains(r) && r.IsPresentInTally))
            {
                row.IsPresentInTally = false;
                row.UpdatedAt = now;
            }

            await _context.SaveChangesAsync(ct);

            foreach (var row in saved)
                _projector.Project(mongoCollection, ToBsonDocument(row));
        }

        /// <summary>
        /// The Mongo copy of a master: camelCase fields ("name", "parentGroup", "openingBalance")
        /// with real numbers, booleans and dates; "TallyMasterId" is the upsert key.
        /// </summary>
        private static BsonDocument ToBsonDocument(object entity)
        {
            var doc = new BsonDocument();
            foreach (var prop in entity.GetType().GetProperties(BindingFlags.Public | BindingFlags.Instance))
            {
                if (!prop.CanRead || prop.GetIndexParameters().Length > 0) continue;
                var value = prop.GetValue(entity);
                var key = prop.Name == "TallyMasterId" ? "TallyMasterId" : CamelCase(prop.Name);

                BsonValue? bson = value switch
                {
                    null => null,
                    string s => s,
                    bool b => b,
                    int i => i,
                    long l => l,
                    decimal d => (double)d,
                    double db => db,
                    Guid g => g.ToString(),
                    DateTimeOffset dto => dto.UtcDateTime,
                    DateTime dt => dt.ToUniversalTime(),
                    Enum e => e.ToString(),
                    _ => null // navigation properties and collections are not copied
                };
                if (bson != null) doc[key] = bson;
            }
            return doc;
        }

        /// <summary>"Name" → "name", "GSTIN" → "gstin", "GSTRegistrationType" → "gstRegistrationType".</summary>
        private static string CamelCase(string name)
        {
            var upper = 0;
            while (upper < name.Length && char.IsUpper(name[upper])) upper++;
            if (upper == 0) return name;
            if (upper == name.Length) return name.ToLowerInvariant();
            var lead = upper > 1 ? upper - 1 : 1; // keep the capital that starts the next word
            return name[..lead].ToLowerInvariant() + name[lead..];
        }
    }
}
