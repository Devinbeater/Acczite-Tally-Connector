using Acczite20.Data;
using Acczite20.Services;
using Acczite20.Services.Sync;
using Acczite20.Services.Tally;
using Microsoft.EntityFrameworkCore;

namespace Acczite.Engine.Endpoints;

/// <summary>
/// Routes behind the Sync Status dashboard, the Sync Health Monitor and the Enterprise
/// Integration Hub. They carry the work those WPF pages did in code-behind.
/// </summary>
public sealed class MonitoringEndpoints : IEndpointModule
{
    public sealed record TallyStatusRequest(bool AddLog);

    public sealed record MonitorSettingsRequest(string? SyncMode, int? BatchSize, int? InterBatchDelayMs);

    private static readonly string[] Modes = { "Auto", "Safe", "Aggressive" };

    public void Map(IEndpointRouteBuilder app)
    {
        // DashboardPage.RefreshTallyStatusAsync / SyncMonitorPage.RefreshDataAsync (first half):
        // three-state Tally detection plus the open company's name.
        app.MapPost("/monitoring/tally-status", async (TallyStatusRequest body, TallyXmlService tally, TallyCompanyService companies, SyncStateMonitor monitor) =>
        {
            TallyConnectionStatus status;
            string? companyName = null;
            string? message = null;

            try
            {
                status = await tally.DetectTallyStatusAsync();
                if (status == TallyConnectionStatus.RunningWithCompany)
                {
                    try { companyName = await companies.GetOpenCompanyAsync(); }
                    catch { /* the status is still valid without the name */ }
                }
            }
            catch (Exception ex)
            {
                status = TallyConnectionStatus.Error;
                message = DbProbe.Sanitize(ex.Message);
            }

            if (body.AddLog)
            {
                switch (status)
                {
                    case TallyConnectionStatus.RunningWithCompany:
                        monitor.AddLog("Tally connection verified", "INFO", "DASHBOARD");
                        break;
                    case TallyConnectionStatus.RunningNoCompany:
                        monitor.AddLog("Tally has no company open", "WARN", "DASHBOARD");
                        break;
                    default:
                        monitor.AddLog("Tally connection failed", "ERROR", "DASHBOARD");
                        break;
                }
            }

            return new
            {
                status = status.ToString(),
                companyName = string.IsNullOrWhiteSpace(companyName) ? null : companyName,
                message,
                checkedAt = DateTimeOffset.Now
            };
        });

        // SyncMonitorPage.RefreshDataAsync (second half): per-entity sync metadata.
        app.MapGet("/monitoring/sync-metadata", async (AppDbContext db, CancellationToken ct) =>
        {
            var orgId = SessionManager.Instance.OrganizationId;
            var relational = db.Database.IsRelational();

            var rows = await db.SyncMetadataRecords
                .AsNoTracking()
                .Where(m => m.OrganizationId == orgId)
                .OrderByDescending(m => m.LastSuccessfulSync)
                .Select(m => new
                {
                    m.EntityType,
                    m.LastSuccessfulSync,
                    m.RecordsSyncedInLastRun,
                    m.IsSyncRunning,
                    m.LastError
                })
                .ToListAsync(ct);

            DateTimeOffset? latest = null;
            foreach (var row in rows)
            {
                if (row.LastSuccessfulSync != null && (latest == null || row.LastSuccessfulSync > latest))
                    latest = row.LastSuccessfulSync;
            }

            return new
            {
                // False when the app is on MongoDB or has no database yet: the metadata table is SQL-only.
                sqlMetadataAvailable = relational,
                totalRecords = rows.Sum(r => r.RecordsSyncedInLastRun),
                lastSuccessfulSync = latest,
                entities = rows.Select(r => new
                {
                    entityName = r.EntityType,
                    lastSync = r.LastSuccessfulSync,
                    recordsSynced = r.RecordsSyncedInLastRun,
                    syncStatus = r.IsSyncRunning ? "RUNNING" : (string.IsNullOrEmpty(r.LastError) ? "SUCCESS" : "ERROR")
                }).ToList()
            };
        });

        // SyncMonitorPage combo boxes: applied to the monitor immediately, as the WPF page did.
        app.MapPut("/monitoring/sync-settings", (MonitorSettingsRequest body, SyncStateMonitor monitor, MonitorBridge bridge) =>
        {
            if (body.SyncMode != null) monitor.SyncMode = NormalizeMode(body.SyncMode);
            if (body.BatchSize != null) monitor.BatchSize = Math.Clamp(body.BatchSize.Value, 1, 1000);
            if (body.InterBatchDelayMs != null) monitor.InterBatchDelayMs = Math.Clamp(body.InterBatchDelayMs.Value, 0, 60000);
            bridge.MarkDirty();
            return new
            {
                syncMode = monitor.SyncMode,
                batchSize = monitor.BatchSize,
                interBatchDelayMs = monitor.InterBatchDelayMs
            };
        });

        // SyncMonitorPage.SyncNow_Click: a full sync with no date range and all collections,
        // using the mode / batch size / delay chosen on that screen.
        app.MapPost("/monitoring/sync-start", async (MonitorSettingsRequest body, SyncRunner runner, SyncStateMonitor monitor, MonitorBridge bridge,
            Acczite.Engine.Licensing.LicenceService licence, CancellationToken ct) =>
        {
            if (SessionManager.Instance.OrganizationId == Guid.Empty)
                return Results.Json(new { error = "Please select a valid organization." }, EngineJson.Options, statusCode: 400);

            // Same answer as POST /sync/start, so the screen can tell a licence refusal from a failed start.
            await licence.EnsureFreshAsync(Acczite.Engine.Licensing.LicenceService.ManualStartMaxAge, ct);
            var decision = licence.Current;
            if (!decision.SyncAllowed)
                return SyncEndpoints.LicenceRefusal(decision.BlockMessage, decision.Status);

            if (monitor.IsSyncing)
                return Results.Json(new { error = "A synchronization is already running for this organization." }, EngineJson.Options, statusCode: 409);

            var mode = NormalizeMode(body.SyncMode);
            var batchSize = Math.Clamp(body.BatchSize ?? monitor.BatchSize, 1, 1000);
            var delayMs = Math.Clamp(body.InterBatchDelayMs ?? monitor.InterBatchDelayMs, 0, 60000);

            monitor.InterBatchDelayMs = delayMs;
            monitor.IsPaused = false;
            monitor.LiveWindowHours = 0;
            monitor.LiveDelayMs = 0;
            monitor.LiveRetries = 0;

            var result = runner.Start(new SyncStartRequest(null, null, mode, null, batchSize));
            if (!result.Started)
                return SyncEndpoints.ToResult(result);
            var runId = result.RunId;

            monitor.AddLog(
                $"Manual sync triggered — Mode: {mode} | Batch: {batchSize} | Delay: {delayMs / 1000.0:0.#}s",
                "INFO", "USER");
            bridge.MarkDirty();

            return Results.Json(new { runId }, EngineJson.Options, statusCode: 202);
        });

        // UnifiedSyncPage.LoadHealthStatusAsync.
        app.MapGet("/monitoring/integration-health", async (AppDbContext db, CancellationToken ct) =>
        {
            var orgId = SessionManager.Instance.OrganizationId;

            var pendingCount = await db.IntegrationEventQueues
                .CountAsync(q => q.OrganizationId == orgId && (q.Status == "Pending" || q.Status == "Processing"), ct);

            var failedCount = await db.IntegrationEventQueues
                .CountAsync(q => q.OrganizationId == orgId && q.Status == "Failed", ct);

            var lastSync = await db.IntegrationAuditLogs
                .AsNoTracking()
                .Where(l => l.OrganizationId == orgId)
                .OrderByDescending(l => l.Timestamp)
                .Select(l => (DateTime?)l.Timestamp)
                .FirstOrDefaultAsync(ct);

            return new { pendingCount, failedCount, lastSync };
        });
    }

    private static string NormalizeMode(string? mode) =>
        Modes.FirstOrDefault(m => string.Equals(m, mode, StringComparison.OrdinalIgnoreCase)) ?? "Auto";
}
