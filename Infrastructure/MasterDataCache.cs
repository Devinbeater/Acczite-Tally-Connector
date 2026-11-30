using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Acczite20.Data;
using Microsoft.EntityFrameworkCore;

namespace Acczite20.Infrastructure
{
    /// <summary>Name → id lookups for the masters, loaded once per sync.</summary>
    public class MasterDataCache
    {
        private readonly AppDbContext _dbContext;
        private Dictionary<string, Guid> _ledgerIds = new(StringComparer.OrdinalIgnoreCase);
        private Dictionary<string, string> _ledgerGroups = new(StringComparer.OrdinalIgnoreCase);
        private Dictionary<string, Guid> _stockItemIds = new(StringComparer.OrdinalIgnoreCase);
        private Dictionary<string, Guid> _voucherTypeIds = new(StringComparer.OrdinalIgnoreCase);

        public MasterDataCache(AppDbContext dbContext)
        {
            _dbContext = dbContext;
        }

        /// <summary>The organisation the lookups were loaded for; Guid.Empty until loaded.</summary>
        public Guid LoadedFor { get; private set; }

        public async Task InitializeAsync(Guid organizationId)
        {
            LoadedFor = organizationId;
            // Names are unique within a Tally company; if two rows share a name (e.g. a
            // renamed ledger that came back) the most recently updated one wins.
            var ledgers = await _dbContext.Ledgers.IgnoreQueryFilters()
                .Where(l => l.OrganizationId == organizationId && !l.IsDeleted)
                .Select(l => new { l.Name, l.Id, l.ParentGroup, l.UpdatedAt })
                .ToListAsync();
            _ledgerIds = ledgers.GroupBy(l => l.Name, StringComparer.OrdinalIgnoreCase)
                .ToDictionary(g => g.Key, g => g.OrderByDescending(x => x.UpdatedAt).First().Id, StringComparer.OrdinalIgnoreCase);
            _ledgerGroups = ledgers.GroupBy(l => l.Name, StringComparer.OrdinalIgnoreCase)
                .ToDictionary(g => g.Key, g => g.OrderByDescending(x => x.UpdatedAt).First().ParentGroup ?? string.Empty, StringComparer.OrdinalIgnoreCase);

            var items = await _dbContext.StockItems.IgnoreQueryFilters()
                .Where(s => s.OrganizationId == organizationId && !s.IsDeleted)
                .Select(s => new { s.Name, s.Id, s.UpdatedAt })
                .ToListAsync();
            _stockItemIds = items.GroupBy(s => s.Name, StringComparer.OrdinalIgnoreCase)
                .ToDictionary(g => g.Key, g => g.OrderByDescending(x => x.UpdatedAt).First().Id, StringComparer.OrdinalIgnoreCase);

            var types = await _dbContext.VoucherTypes.IgnoreQueryFilters()
                .Where(v => v.OrganizationId == organizationId && !v.IsDeleted)
                .Select(v => new { v.Name, v.Id, v.UpdatedAt })
                .ToListAsync();
            _voucherTypeIds = types.GroupBy(v => v.Name, StringComparer.OrdinalIgnoreCase)
                .ToDictionary(g => g.Key, g => g.OrderByDescending(x => x.UpdatedAt).First().Id, StringComparer.OrdinalIgnoreCase);
        }

        public int LedgerCount => _ledgerIds.Count;

        public Guid GetLedgerId(string name) => name != null && _ledgerIds.TryGetValue(name, out var id) ? id : Guid.Empty;
        public string GetLedgerGroup(string name) => name != null && _ledgerGroups.TryGetValue(name, out var g) ? g : string.Empty;
        public Guid GetStockItemId(string name) => name != null && _stockItemIds.TryGetValue(name, out var id) ? id : Guid.Empty;
        public Guid GetVoucherTypeId(string name) => name != null && _voucherTypeIds.TryGetValue(name, out var id) ? id : Guid.Empty;
    }
}
