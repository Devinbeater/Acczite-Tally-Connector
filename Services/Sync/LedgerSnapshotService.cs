using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Acczite20.Data;
using Acczite20.Models.Warehouse;
using Microsoft.EntityFrameworkCore;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Monthly per-ledger totals used by the analytics pages. Each month that a sync touches
    /// is recomputed from the report rows (never added to), so syncing again cannot inflate it.
    /// Debit-positive: ClosingBalance = opening + all debits − all credits up to month end.
    /// </summary>
    public class LedgerSnapshotService
    {
        private readonly AppDbContext _dbContext;

        public LedgerSnapshotService(AppDbContext dbContext)
        {
            _dbContext = dbContext;
        }

        public async Task RecomputeAsync(Guid organizationId, IEnumerable<(Guid LedgerId, int Year, int Month)> keys)
        {
            var distinct = keys.Where(k => k.LedgerId != Guid.Empty).Distinct().ToList();
            if (distinct.Count == 0) return;

            var ledgerIds = distinct.Select(k => k.LedgerId).Distinct().ToList();
            var openings = await _dbContext.Ledgers.IgnoreQueryFilters()
                .Where(l => l.OrganizationId == organizationId && ledgerIds.Contains(l.Id))
                .Select(l => new { l.Id, l.OpeningBalance })
                .ToDictionaryAsync(l => l.Id, l => l.OpeningBalance);

            foreach (var key in distinct)
            {
                var start = new DateTimeOffset(key.Year, key.Month, 1, 0, 0, 0, TimeSpan.Zero);
                var end = start.AddMonths(1);

                var month = _dbContext.FactLedgerEntries.IgnoreQueryFilters()
                    .Where(f => f.OrganizationId == organizationId && f.LedgerId == key.LedgerId && !f.IsDeleted
                                && f.VoucherDate >= start && f.VoucherDate < end);
                var debit = await month.SumAsync(f => f.Debit);
                var credit = await month.SumAsync(f => f.Credit);

                var upToEnd = _dbContext.FactLedgerEntries.IgnoreQueryFilters()
                    .Where(f => f.OrganizationId == organizationId && f.LedgerId == key.LedgerId && !f.IsDeleted
                                && f.VoucherDate < end);
                var running = await upToEnd.SumAsync(f => f.Debit) - await upToEnd.SumAsync(f => f.Credit);

                var snapshot = await _dbContext.LedgerBalanceSnapshots.IgnoreQueryFilters()
                    .FirstOrDefaultAsync(s => s.OrganizationId == organizationId && s.LedgerId == key.LedgerId
                                              && s.Year == key.Year && s.Month == key.Month);

                if (snapshot == null)
                {
                    snapshot = new LedgerBalanceSnapshot
                    {
                        Id = Guid.NewGuid(),
                        OrganizationId = organizationId,
                        LedgerId = key.LedgerId,
                        Year = key.Year,
                        Month = key.Month,
                        CreatedAt = DateTimeOffset.UtcNow
                    };
                    _dbContext.LedgerBalanceSnapshots.Add(snapshot);
                }

                snapshot.DebitTotal = debit;
                snapshot.CreditTotal = credit;
                snapshot.ClosingBalance = openings.GetValueOrDefault(key.LedgerId) + running;
                snapshot.IsDeleted = false;
                snapshot.UpdatedAt = DateTimeOffset.UtcNow;
            }

            await _dbContext.SaveChangesAsync();
            _dbContext.ChangeTracker.Clear();
        }

        /// <summary>Kept for older callers: recomputes the months these rows fall in.</summary>
        public Task UpdateSnapshotsAsync(Guid organizationId, List<FactLedgerEntry> entries) =>
            RecomputeAsync(organizationId, entries.Select(e => (e.LedgerId, e.VoucherDate.Year, e.VoucherDate.Month)));
    }
}
