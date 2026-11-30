using System.Globalization;
using Acczite20.Data;
using Acczite20.Models;
using Acczite20.Services;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

namespace Acczite.Engine.Endpoints;

/// <summary>
/// Data for the Reports screen (the WPF ReportsPage did this work in its code-behind) and a
/// ledger-to-group lookup used by the comparative Profit &amp; Loss screen.
/// Every query is scoped to the signed-in organisation. Nothing here writes files; the UI
/// saves CSV text through the desktop bridge.
/// </summary>
public sealed class ReportEndpoints : IEndpointModule
{
    private const int MaxRows = 1000;
    private const string TallyToDb = "Tally to database";
    private static readonly CultureInfo India = CultureInfo.GetCultureInfo("en-IN");

    /// <summary>One line of a generated report. Mirrors ReportRow in the WPF ReportsPage.</summary>
    public sealed class ReportRow
    {
        public DateTimeOffset? Timestamp { get; set; }
        public string Collection { get; set; } = "";
        public int RecordCount { get; set; }
        /// <summary>"Success", "Failed" or "Active".</summary>
        public string Status { get; set; } = "";
        public string Direction { get; set; } = "";
        public string Details { get; set; } = "";
    }

    public void Map(IEndpointRouteBuilder app)
    {
        // type: sync-history | ledger-summary | voucher-register | error-log | collection-overview
        // from / to: local calendar dates (yyyy-MM-dd), both inclusive.
        app.MapGet("/reports/generate", async (
            [FromQuery(Name = "type")] string? type,
            [FromQuery(Name = "from")] DateTime? fromDate,
            [FromQuery(Name = "to")] DateTime? toDate,
            AppDbContext db,
            CancellationToken ct) =>
        {
            var session = SessionManager.Instance;
            var dbType = session.SelectedDatabaseType;

            if (!session.IsConnected || string.IsNullOrWhiteSpace(dbType))
                return Empty("No database is configured. Set one up in Settings, then run a sync.");
            if (string.Equals(dbType, "MongoDB", StringComparison.OrdinalIgnoreCase))
                return Empty("These reports read the SQL tables and are not available for a MongoDB connection.");

            var fromDay = (fromDate ?? DateTime.Today.AddDays(-7)).Date;
            var toDay = (toDate ?? DateTime.Today).Date;
            if (fromDay > toDay)
                return Results.Json(new { error = "The From date must not be after the To date." }, EngineJson.Options, statusCode: 400);

            // Whole local days: [start, end)
            var start = new DateTimeOffset(DateTime.SpecifyKind(fromDay, DateTimeKind.Local));
            var end = new DateTimeOffset(DateTime.SpecifyKind(toDay.AddDays(1), DateTimeKind.Local));
            var orgId = session.OrganizationId;

            List<ReportRow> rows;
            switch ((type ?? "sync-history").Trim().ToLowerInvariant())
            {
                case "sync-history":
                    rows = await SyncHistoryAsync(db, orgId, start, end, errorsOnly: false, ct);
                    break;
                case "error-log":
                    rows = await SyncHistoryAsync(db, orgId, start, end, errorsOnly: true, ct);
                    break;
                case "ledger-summary":
                    rows = await LedgerSummaryAsync(db, orgId, start, end, ct);
                    break;
                case "voucher-register":
                    rows = await VoucherRegisterAsync(db, orgId, start, end, ct);
                    break;
                case "collection-overview":
                    rows = await CollectionOverviewAsync(db, orgId, ct);
                    break;
                default:
                    return Results.Json(new { error = $"Unknown report type '{type}'." }, EngineJson.Options, statusCode: 400);
            }

            return Results.Json(new { rows, truncated = rows.Count >= MaxRows, note = (string?)null }, EngineJson.Options);
        });

        // Parent group of every warehouse ledger. FinancialAnalysisService.GetComparativeProfitLossAsync
        // leaves VarianceReportRow.GroupName empty; the UI fills the Group column from this.
        app.MapGet("/reports/ledger-groups", async (AppDbContext db, CancellationToken ct) =>
        {
            var session = SessionManager.Instance;
            if (!session.IsConnected
                || string.IsNullOrWhiteSpace(session.SelectedDatabaseType)
                || string.Equals(session.SelectedDatabaseType, "MongoDB", StringComparison.OrdinalIgnoreCase))
                return Results.Json(Array.Empty<object>(), EngineJson.Options);

            var orgId = session.OrganizationId;
            var groups = await db.DimLedgers
                .Where(l => l.OrganizationId == orgId)
                .Select(l => new { ledgerId = l.Id, groupName = l.ParentGroupName })
                .ToListAsync(ct);

            return Results.Json(groups, EngineJson.Options);
        });
    }

    private static IResult Empty(string note) =>
        Results.Json(new { rows = new List<ReportRow>(), truncated = false, note }, EngineJson.Options);

    private static bool IsError(string? level) =>
        string.Equals(level, "ERROR", StringComparison.OrdinalIgnoreCase)
        || string.Equals(level, "CRITICAL", StringComparison.OrdinalIgnoreCase);

    /// <summary>Sync log lines, newest first. Same query as the WPF "Sync History" report.</summary>
    private static async Task<List<ReportRow>> SyncHistoryAsync(
        AppDbContext db, Guid orgId, DateTimeOffset start, DateTimeOffset end, bool errorsOnly, CancellationToken ct)
    {
        var query = db.SyncLogs
            .IgnoreQueryFilters()
            .Where(x => x.OrganizationId == orgId && x.Timestamp >= start && x.Timestamp < end);

        if (errorsOnly)
            query = query.Where(x => x.Level == "ERROR" || x.Level == "Error" || x.Level == "error"
                                  || x.Level == "CRITICAL" || x.Level == "Critical" || x.Level == "critical");

        var logs = await query
            .OrderByDescending(x => x.Timestamp)
            .Take(MaxRows)
            .Select(x => new { x.Timestamp, x.Level, x.Message, x.EntityType })
            .ToListAsync(ct);

        return logs.Select(x => new ReportRow
        {
            Timestamp = x.Timestamp,
            Collection = string.IsNullOrWhiteSpace(x.EntityType) ? "General" : x.EntityType,
            RecordCount = 1,
            Status = IsError(x.Level) ? "Failed" : "Success",
            Direction = TallyToDb,
            Details = x.Message ?? ""
        }).ToList();
    }

    /// <summary>Per ledger: number of entries and the debit / credit movement in the period.</summary>
    private static async Task<List<ReportRow>> LedgerSummaryAsync(
        AppDbContext db, Guid orgId, DateTimeOffset start, DateTimeOffset end, CancellationToken ct)
    {
        var ledgers = await db.LedgerEntries
            .IgnoreQueryFilters()
            .Where(e => e.OrganizationId == orgId && !e.IsDeleted
                     && !e.Voucher.IsDeleted && !e.Voucher.IsCancelled && !e.Voucher.IsOptional
                     && e.Voucher.VoucherDate >= start && e.Voucher.VoucherDate < end)
            .GroupBy(e => e.LedgerName)
            .Select(g => new
            {
                Name = g.Key,
                Count = g.Count(),
                Debit = g.Sum(e => e.DebitAmount),
                Credit = g.Sum(e => e.CreditAmount),
                Last = g.Max(e => e.Voucher.VoucherDate)
            })
            .OrderByDescending(x => x.Count)
            .Take(MaxRows)
            .ToListAsync(ct);

        return ledgers.Select(l =>
        {
            var net = l.Debit - l.Credit;
            var side = net > 0 ? " Dr" : net < 0 ? " Cr" : "";
            return new ReportRow
            {
                Timestamp = l.Last,
                Collection = string.IsNullOrWhiteSpace(l.Name) ? "(unnamed ledger)" : l.Name,
                RecordCount = l.Count,
                Status = "Success",
                Direction = TallyToDb,
                Details = string.Format(India, "Debit ₹{0:N2}, Credit ₹{1:N2}, Net ₹{2:N2}{3}", l.Debit, l.Credit, Math.Abs(net), side)
            };
        }).ToList();
    }

    /// <summary>Per voucher type: number of vouchers and their total value in the period.</summary>
    private static async Task<List<ReportRow>> VoucherRegisterAsync(
        AppDbContext db, Guid orgId, DateTimeOffset start, DateTimeOffset end, CancellationToken ct)
    {
        var types = await db.Vouchers
            .IgnoreQueryFilters()
            .Where(v => v.OrganizationId == orgId && !v.IsDeleted && !v.IsCancelled && !v.IsOptional
                     && v.VoucherDate >= start && v.VoucherDate < end)
            .GroupBy(v => v.VoucherType.Name)
            .Select(g => new
            {
                Name = g.Key,
                Count = g.Count(),
                Total = g.Sum(v => v.TotalAmount),
                Last = g.Max(v => v.VoucherDate)
            })
            .OrderByDescending(x => x.Count)
            .Take(MaxRows)
            .ToListAsync(ct);

        return types.Select(t => new ReportRow
        {
            Timestamp = t.Last,
            Collection = string.IsNullOrWhiteSpace(t.Name) ? "(unknown type)" : t.Name,
            RecordCount = t.Count,
            Status = "Success",
            Direction = TallyToDb,
            Details = string.Format(India, "Total: ₹{0:N2}", t.Total)
        }).ToList();
    }

    /// <summary>Row counts of the synced master and transaction tables (not date-filtered).</summary>
    private static async Task<List<ReportRow>> CollectionOverviewAsync(AppDbContext db, Guid orgId, CancellationToken ct)
    {
        return new List<ReportRow>
        {
            await CountAsync(db.Ledgers, "Ledgers", orgId, ct),
            await CountAsync(db.AccountingGroups, "Groups", orgId, ct),
            await CountAsync(db.VoucherTypes, "Voucher Types", orgId, ct),
            await CountAsync(db.Vouchers, "Vouchers", orgId, ct),
            await CountAsync(db.StockItems, "Stock Items", orgId, ct),
            await CountAsync(db.StockGroups, "Stock Groups", orgId, ct),
            await CountAsync(db.StockCategories, "Stock Categories", orgId, ct),
            await CountAsync(db.CostCentres, "Cost Centres", orgId, ct),
            await CountAsync(db.Currencies, "Currencies", orgId, ct),
            await CountAsync(db.Units, "Units", orgId, ct),
            await CountAsync(db.Godowns, "Godowns", orgId, ct)
        };
    }

    private static async Task<ReportRow> CountAsync<T>(DbSet<T> set, string name, Guid orgId, CancellationToken ct)
        where T : BaseEntity
    {
        var query = set.IgnoreQueryFilters().Where(e => e.OrganizationId == orgId && !e.IsDeleted);
        var count = await query.CountAsync(ct);
        DateTimeOffset? last = count == 0 ? null : await query.MaxAsync(e => (DateTimeOffset?)e.UpdatedAt, ct);

        return new ReportRow
        {
            Timestamp = last,
            Collection = name,
            RecordCount = count,
            Status = "Active",
            Direction = TallyToDb,
            Details = count == 0 ? "No records synced yet" : "Timestamp is the most recent record update"
        };
    }
}
