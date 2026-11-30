using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using Acczite20.Data;
using Acczite20.Infrastructure;
using Acczite20.Models;
using Acczite20.Services;
using Acczite20.Services.Tally;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Acczite20.Services.Sync
{
    public enum SyncMode
    {
        Full,        // Uses UI dates, overrides cursor
        Incremental, // Uses LastSuccessfulSync from DB
        Repair       // Re-fetches specific range, potentially overwrites
    }

    public interface ISyncLockProvider
    {
        Task<bool> AcquireLockAsync(string resource, TimeSpan timeout, CancellationToken ct);
        Task ReleaseLockAsync(string resource);
    }

    public class LocalSyncLockProvider : ISyncLockProvider
    {
        private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, SemaphoreSlim> _locks = new();
        public async Task<bool> AcquireLockAsync(string resource, TimeSpan timeout, CancellationToken ct)
        {
            var semaphore = _locks.GetOrAdd(resource, _ => new SemaphoreSlim(1, 1));
            return await semaphore.WaitAsync(timeout, ct);
        }
        public async Task ReleaseLockAsync(string resource)
        {
            if (_locks.TryGetValue(resource, out var semaphore)) semaphore.Release();
            await Task.CompletedTask;
        }
    }

    public enum SyncRunResult
    {
        Started,
        Ignored,
        Failed,
        Cancelled
    }

    /// <summary>
    /// Runs one sync of a Tally company into the configured database:
    ///   1. checks Tally and picks the company (the one selected in the app, or the only open one);
    ///   2. masters (groups, ledgers, voucher types, stock…) — skipped when Tally's master
    ///      AlterID has not moved since the last sync;
    ///   3. vouchers that failed before (dead letters) are fetched again by id;
    ///   4. vouchers:
    ///        Full  — every day in the range, window by window; vouchers deleted in Tally are
    ///                removed per window;
    ///        Delta — only vouchers created/altered since the last sync (Tally AlterID), plus a
    ///                periodic id check that removes deleted vouchers and fetches missed ones.
    ///      Auto picks Delta when a previous full sync left a cursor and no dates were given.
    /// </summary>
    public class TallySyncOrchestrator
    {
        private const int SCHEMA_VERSION = 3;
        private const long AlterPageSize = 5000;
        private static readonly TimeSpan IdScanInterval = TimeSpan.FromHours(6);
        private const string CursorEntity = "VoucherCursor";
        private const string MongoCursorCollection = "tallysyncstate";

        private readonly ILogger<TallySyncOrchestrator> _logger;
        private readonly TallyXmlService _tallyService;
        private readonly TallyXmlParser _xmlParser;
        private readonly SyncStateMonitor _syncMonitor;
        private readonly TallyMasterSyncService _masterSyncService;
        private readonly IServiceScopeFactory _scopeFactory;
        private readonly MongoService _mongoService;
        private readonly TallyCompanyService _tallyCompanyService;
        private readonly DeadLetterReplayService _replayService;
        private readonly IMongoProjector _projector;
        private readonly ISyncLockProvider _lockProvider;
        private readonly ISyncControlService _control;
        private readonly ISyncPermissionGate _permissionGate;
        private DateTimeOffset _lastPermissionCheck = DateTimeOffset.MinValue;
        private SyncOwner _currentOwner;

        private Guid _currentRunId;
        private bool _isSyncRunning;
        private CancellationTokenSource? _continuousSyncCts;
        private MasterDataCache? _cache;

        public bool IsSyncRunning => _isSyncRunning;
        public bool IsContinuousSyncRunning => _continuousSyncCts != null;

        /// <summary>
        /// Set when the last run on this instance was refused or stopped by the permission gate
        /// (licence), with the gate's reason; null otherwise. Lets a host show licence wording
        /// instead of a generic failure. Cleared when the next run starts.
        /// </summary>
        public string? LastBlockReason { get; private set; }

        public TallySyncOrchestrator(
            ILogger<TallySyncOrchestrator> logger,
            TallyXmlService tallyService,
            TallyXmlParser xmlParser,
            SyncStateMonitor syncMonitor,
            TallyMasterSyncService masterSyncService,
            IServiceScopeFactory scopeFactory,
            MongoService mongoService,
            ISyncLockProvider lockProvider,
            TallyCompanyService tallyCompanyService,
            DeadLetterReplayService replayService,
            IMongoProjector projector,
            ISyncControlService control,
            ISyncPermissionGate? permissionGate = null)
        {
            // Hosts that register no gate (the WPF app today) allow every sync.
            _permissionGate = permissionGate ?? AllowAllSyncPermissionGate.Instance;
            _logger = logger;
            _tallyService = tallyService;
            _xmlParser = xmlParser;
            _syncMonitor = syncMonitor;
            _masterSyncService = masterSyncService;
            _scopeFactory = scopeFactory;
            _mongoService = mongoService;
            _lockProvider = lockProvider;
            _tallyCompanyService = tallyCompanyService;
            _replayService = replayService;
            _projector = projector;
            _control = control;
        }

        private static bool IsMongoMode =>
            string.Equals(SessionManager.Instance.SelectedDatabaseType, DatabaseSettings.MongoDb, StringComparison.OrdinalIgnoreCase);

        /// <summary>Everything one run needs, built after the company is known.</summary>
        private sealed class RunContext
        {
            public required Guid OrgId { get; init; }
            public required Guid RunId { get; init; }
            public required Company Company { get; init; }
            public required TallyCompanyInfo Tally { get; init; }
            public required DateTimeOffset BooksFrom { get; init; }
            public required VoucherSyncChunkScheduler Scheduler { get; init; }
            public required TallyVoucherRequestExecutor Executor { get; init; }
            public required VoucherSyncController Controller { get; init; }
            public required VoucherSyncDbWriter Writer { get; init; }
            public required System.Diagnostics.Stopwatch Stopwatch { get; init; }
            public Guid CompanyId => Company.Id;
            public long MaxAlterSeen { get; set; }
            public int Saved { get; set; }
            public int Rejected { get; set; }
            public int Deleted { get; set; }
            public int MastersSaved { get; set; }
        }

        private sealed class VoucherCursor
        {
            public long? LastAlterId { get; set; }
            public long? LastMasterAlterId { get; set; }
            public DateTimeOffset? LastIdScanAt { get; set; }
            public DateTimeOffset? LastSuccessfulSync { get; set; }
        }

        // ════════════════════════════════════════════════════════════════════════
        //  Entry points
        // ════════════════════════════════════════════════════════════════════════

        public async Task<SyncRunResult> RunFullSyncAsync(Guid orgId, DateTimeOffset? fromDate = null, DateTimeOffset? toDate = null,
            CancellationToken ct = default, IEnumerable<string>? selectedCollections = null, Guid? runId = null)
        {
            var activeRunId = runId ?? Guid.NewGuid();
            var lockKey = $"sync:{orgId}";
            if (!await _lockProvider.AcquireLockAsync(lockKey, TimeSpan.FromSeconds(2), ct))
            {
                _syncMonitor.FailRun("Active Sync Detected: A background or manual synchronization is already in progress.");
                return SyncRunResult.Ignored;
            }

            try
            {
                _syncMonitor.Reset();
                _syncMonitor.SetStage("Initialization", "Preparing synchronization environment...", 5, true);
                return await RunSyncCycleInternalAsync(activeRunId, ct, fromDate, toDate, selectedCollections, SyncOwner.Manual);
            }
            catch (OperationCanceledException) { return SyncRunResult.Cancelled; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Manual sync failed [RunId={RunId}]", activeRunId);
                return SyncRunResult.Failed;
            }
            finally { await _lockProvider.ReleaseLockAsync(lockKey); }
        }

        public async Task<SyncRunResult> RunSyncCycleAsync(CancellationToken ct)
        {
            try { return await RunSyncCycleInternalAsync(Guid.NewGuid(), ct); }
            catch (OperationCanceledException) { return SyncRunResult.Cancelled; }
            catch { return SyncRunResult.Failed; }
        }

        /// <summary>A short sync of the last few days, then a count of what was saved.</summary>
        public async Task RunDryRunValidationAsync(Guid orgId, CancellationToken ct)
        {
            var today = TallyValue.Day(DateTimeOffset.Now);
            var from = today.AddDays(-2);
            var result = await RunFullSyncAsync(orgId, from, today, ct);
            _syncMonitor.AddLog($"Dry run ({from:dd-MMM} to {today:dd-MMM}) finished: {result}.", result == SyncRunResult.Started ? "SUCCESS" : "WARNING", "VALIDATION");
        }

        public async Task<SyncRunResult> RunSyncCycleInternalAsync(Guid runId, CancellationToken ct, DateTimeOffset? fromDate = null,
            DateTimeOffset? toDate = null, IEnumerable<string>? selectedCollections = null, SyncOwner owner = SyncOwner.HostedService)
        {
            var orgId = SessionManager.Instance.OrganizationId;
            if (orgId == Guid.Empty && string.IsNullOrEmpty(SessionManager.Instance.OrganizationObjectId))
            {
                _syncMonitor.AddLog("Sync aborted: no signed-in organisation. Please log in first.", "ERROR", "ORCHESTRATOR");
                return SyncRunResult.Ignored;
            }

            if (!SessionManager.Instance.IsConnected)
            {
                _syncMonitor.FailRun("No database is configured. Open Settings → Database Configuration first.");
                return SyncRunResult.Failed;
            }

            // Every way of starting a sync (manual, background cycle, continuous loop, dead-letter
            // retry) passes here, so the permission gate (licence) covers all of them.
            LastBlockReason = null;
            var permission = await AskPermissionAsync(orgId, owner, ct);
            if (!permission.Allowed)
            {
                LastBlockReason = permission.Reason ?? "not permitted";
                _syncMonitor.FailRun($"Sync blocked: {permission.Reason}");
                return SyncRunResult.Failed;
            }

            if (!_control.TryStart(orgId, owner, runId))
            {
                AddLog(orgId, runId, $"A sync is already running ({_control.GetState(orgId).Owner}). Ignoring this request.", "WARNING", "CONCURRENCY");
                return SyncRunResult.Ignored;
            }

            _isSyncRunning = true;
            _currentRunId = runId;
            _currentOwner = owner;

            var state = _control.GetState(orgId);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, state.Cts.Token);
            var effectiveCt = linkedCts.Token;

            try
            {
                var collections = selectedCollections?.Where(c => !string.IsNullOrWhiteSpace(c)).ToList() ?? new List<string>();
                bool isFullRun = collections.Count == 0;
                bool replayOnly = collections.Count > 0 && collections.All(c => c.Contains("Dead", StringComparison.OrdinalIgnoreCase));
                bool syncMasters = !replayOnly && (isFullRun || collections.Any(c =>
                    c.Contains("Ledger", StringComparison.OrdinalIgnoreCase) || c.Contains("Group", StringComparison.OrdinalIgnoreCase) ||
                    c.Contains("Voucher Type", StringComparison.OrdinalIgnoreCase) || c.Contains("Currency", StringComparison.OrdinalIgnoreCase) ||
                    c.Contains("Stock", StringComparison.OrdinalIgnoreCase) || c.Contains("Unit", StringComparison.OrdinalIgnoreCase) ||
                    c.Contains("Godown", StringComparison.OrdinalIgnoreCase) || c.Contains("Cost", StringComparison.OrdinalIgnoreCase)));
                bool syncVouchers = !replayOnly && (isFullRun || collections.Any(c =>
                    c.Equals("Voucher", StringComparison.OrdinalIgnoreCase) || c.Equals("Vouchers", StringComparison.OrdinalIgnoreCase) ||
                    c.Equals("Day Book", StringComparison.OrdinalIgnoreCase) || c.Equals("Daybook", StringComparison.OrdinalIgnoreCase)));

                if (!_syncMonitor.IsSyncing)
                    _syncMonitor.BeginRun("Starting sync...", $"Mode: {_syncMonitor.SyncMode}");
                else
                    _syncMonitor.SetStage("Initializing sync", $"Mode: {_syncMonitor.SyncMode}", 5, true);

                Guard(orgId, runId, effectiveCt);
                state.Status = SyncLifecycle.Running;
                _control.UpdateHeartbeat(orgId, runId, "Running");

                // The SQL tables must exist and follow the current rules before anything is
                // written. Cheap when they already do; upgrades a database from an older build.
                if (!IsMongoMode)
                {
                    using var schemaScope = _scopeFactory.CreateScope();
                    var schemaDb = schemaScope.ServiceProvider.GetRequiredService<AppDbContext>();
                    var schema = await DatabaseSchemaService.EnsureSchemaAsync(schemaDb, effectiveCt);
                    if (!schema.Ok)
                    {
                        _syncMonitor.FailRun(schema.Message);
                        return SyncRunResult.Failed;
                    }
                    if (!schema.Message.StartsWith("All Acczite tables are already", StringComparison.Ordinal))
                        AddLog(orgId, runId, schema.Message, "INFO", "SCHEMA");
                }
                AddLog(orgId, runId, $"Sync started. Mode={_syncMonitor.SyncMode}, Owner={owner}, Tally={TallyXmlService.BuildTallyEndpoint(SessionManager.Instance.TallyHost, SessionManager.Instance.TallyXmlPort).Url}", "INFO");

                // ── 1. Tally and company ────────────────────────────────────────
                var status = await _tallyService.DetectTallyStatusAsync();
                if (status != TallyConnectionStatus.RunningWithCompany)
                {
                    _syncMonitor.FailRun(status switch
                    {
                        TallyConnectionStatus.NotRunning => TallyXmlService.IsLocalTally
                            ? "Tally is not running on this PC (or its XML port is closed)."
                            : $"Cannot reach Tally at {TallyXmlService.BuildTallyEndpoint(SessionManager.Instance.TallyHost, SessionManager.Instance.TallyXmlPort).Url}. Check the host, port and that the port is reachable from here.",
                        TallyConnectionStatus.RunningNoCompany => "Tally is running but no company is open.",
                        _ => $"Tally connection failed: {status}"
                    });
                    return SyncRunResult.Failed;
                }

                Guard(orgId, runId, effectiveCt);
                var ctx = await BuildRunContextAsync(orgId, runId, effectiveCt);
                if (ctx == null) return SyncRunResult.Failed; // FailRun already explains why
                AddLog(orgId, runId, $"Company: {ctx.Tally.Name} (books from {ctx.BooksFrom:dd-MMM-yyyy}).", "INFO");

                var cursor = await LoadCursorAsync(ctx);

                // ── 2. Masters ──────────────────────────────────────────────────
                if (syncMasters)
                {
                    Guard(orgId, runId, effectiveCt);
                    var localLedgers = await CountLocalLedgersAsync(orgId);
                    var unchanged = ctx.Tally.AltMstId > 0 && cursor.LastMasterAlterId == ctx.Tally.AltMstId && localLedgers > 0;
                    if (unchanged && !string.Equals(_syncMonitor.SyncMode, "Full", StringComparison.OrdinalIgnoreCase))
                    {
                        AddLog(orgId, runId, "Masters unchanged in Tally since the last sync; skipped.", "INFO", "MASTERS");
                    }
                    else
                    {
                        _control.UpdateHeartbeat(orgId, runId, "Syncing Masters");
                        _syncMonitor.SetStage("Masters Sync", "Groups, ledgers, voucher types, stock…", 20, true);
                        var mastersBefore = _syncMonitor.TotalRecordsSynced;
                        await _masterSyncService.SyncAllMastersAsync(orgId, force: localLedgers == 0, effectiveCt);
                        // Read now: voucher saves later overwrite the monitor's running total.
                        ctx.MastersSaved = _syncMonitor.TotalRecordsSynced - mastersBefore;
                        if (ctx.Tally.AltMstId > 0) cursor.LastMasterAlterId = ctx.Tally.AltMstId;
                    }
                }

                // ── 3 & 4. Dead letters and vouchers ───────────────────────────
                if (syncVouchers || replayOnly)
                {
                    await InitializeCacheAsync(orgId);
                    if (_cache!.LedgerCount == 0)
                        AddLog(orgId, runId, "No ledgers in the database yet; vouchers will wait in the retry queue until masters are synced.", "WARNING", "VALIDATION");

                    _control.UpdateHeartbeat(orgId, runId, "Replaying Failed Vouchers");
                    _syncMonitor.SetStage("Retrying failed vouchers", "Fetching vouchers that could not be saved before...", 35, true);
                    await ReplayDeadLettersAsync(ctx, effectiveCt);
                }

                if (syncVouchers)
                {
                    await SyncVouchersAsync(ctx, cursor, fromDate, toDate, effectiveCt);
                }

                cursor.LastSuccessfulSync = DateTimeOffset.UtcNow;
                await SaveCursorAsync(ctx, cursor);

                _control.EnsureOwnership(orgId, runId);
                _syncMonitor.CompleteRun(
                    $"Sync finished in {ctx.Stopwatch.Elapsed.TotalSeconds:0}s. Vouchers saved: {ctx.Saved}, removed (deleted in Tally): {ctx.Deleted}, " +
                    $"waiting for retry: {ctx.Rejected}. Masters updated: {ctx.MastersSaved}.");
                AddLog(orgId, runId, $"Sync complete. Saved {ctx.Saved}, removed {ctx.Deleted}, queued for retry {ctx.Rejected}.", "SUCCESS");
                return SyncRunResult.Started;
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("Sync [RunId={RunId}] cancelled for {Org}", runId, orgId);
                _syncMonitor.CancelRun("Synchronization stopped by the user or the watchdog.");
                return SyncRunResult.Cancelled;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Sync [RunId={RunId}] failed.", runId);
                _syncMonitor.AddLog($"Sync failed: {ex.Message}", "ERROR", "ORCHESTRATOR");
                _syncMonitor.FailRun(ex.Message);
                return SyncRunResult.Failed;
            }
            finally
            {
                _isSyncRunning = false;
                _currentRunId = Guid.Empty;

                // A run that already ended as failed, cancelled or successful keeps its own
                // stage and message; overwriting them here made a failed sync read "Sync complete".
                if (_syncMonitor.Status == SyncStatus.Running || _syncMonitor.Status == SyncStatus.Idle)
                {
                    _syncMonitor.SetStage("Sync complete", "Done", 100);
                }

                var finalLifecycle = _syncMonitor.Status switch
                {
                    SyncStatus.Success => SyncLifecycle.Completed,
                    SyncStatus.Failed => SyncLifecycle.Failed,
                    SyncStatus.Cancelled => SyncLifecycle.Cancelled,
                    _ => SyncLifecycle.Idle
                };
                _control.Complete(orgId, runId, finalLifecycle);
            }
        }

        /// <summary>Fetches dead-lettered vouchers again, as its own short run.</summary>
        public Task<SyncRunResult> ReplayDeadLettersOnlyAsync(CancellationToken ct) =>
            RunSyncCycleInternalAsync(Guid.NewGuid(), ct, null, null, new[] { "Dead Letters" }, SyncOwner.Manual);

        // ════════════════════════════════════════════════════════════════════════
        //  Company and run setup
        // ════════════════════════════════════════════════════════════════════════

        private async Task<RunContext?> BuildRunContextAsync(Guid orgId, Guid runId, CancellationToken ct)
        {
            var open = await _tallyService.GetOpenCompaniesAsync();
            if (open.Count == 0)
            {
                _syncMonitor.FailRun("Tally is running but no company is open.");
                return null;
            }

            var selected = SessionManager.Instance.TallyCompanyName?.Trim();
            var tally = open.FirstOrDefault(c => string.Equals(c.Name, selected, StringComparison.OrdinalIgnoreCase));
            if (tally == null)
            {
                if (!TallyXmlService.IsUnresolvedCompany(selected))
                {
                    _syncMonitor.FailRun($"The company \"{selected}\" is not open in Tally. Open companies: {string.Join(", ", open.Select(c => c.Name))}. Open it in Tally or choose another company.");
                    return null;
                }
                if (open.Count > 1)
                {
                    _syncMonitor.FailRun($"{open.Count} companies are open in Tally ({string.Join(", ", open.Select(c => c.Name))}). Choose which one to sync.");
                    return null;
                }
                tally = open[0];
            }
            SessionManager.Instance.TallyCompanyName = tally.Name;

            var company = await EnsureCompanyAsync(orgId, tally, ct);

            var booksFrom = tally.BooksFrom ?? new DateTimeOffset(DateTimeOffset.Now.Month >= 4 ? DateTimeOffset.Now.Year - 1 : DateTimeOffset.Now.Year - 2, 4, 1, 0, 0, 0, TimeSpan.Zero);

            var safe = string.Equals(_syncMonitor.SyncMode, "Safe", StringComparison.OrdinalIgnoreCase);
            var batch = _syncMonitor.BatchSize > 0 ? _syncMonitor.BatchSize : 50;
            var scheduler = new VoucherSyncChunkScheduler(initialDays: safe ? 1 : 7, linesBatchSize: Math.Min(batch, safe ? 25 : 100));
            if (safe) scheduler.ActivateSafeMode();

            var executor = new TallyVoucherRequestExecutor(_tallyService, _xmlParser, scheduler, _syncMonitor, _control);
            var stopwatch = System.Diagnostics.Stopwatch.StartNew();
            var writer = new VoucherSyncDbWriter(orgId, _scopeFactory, _syncMonitor, new VoucherSyncProgressAggregator(), stopwatch, _projector, _control, 200);
            var controller = new VoucherSyncController(scheduler, executor, _syncMonitor, _tallyService, _control);

            return new RunContext
            {
                OrgId = orgId,
                RunId = runId,
                Company = company,
                Tally = tally,
                BooksFrom = TallyValue.Day(booksFrom),
                Scheduler = scheduler,
                Executor = executor,
                Controller = controller,
                Writer = writer,
                Stopwatch = stopwatch,
            };
        }

        /// <summary>
        /// The company row for this Tally company. Its id is derived from the organisation and
        /// Tally's company GUID, so it stays the same across restarts and databases.
        /// </summary>
        private async Task<Company> EnsureCompanyAsync(Guid orgId, TallyCompanyInfo tally, CancellationToken ct)
        {
            using var scope = _scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
            var name = tally.Name!;

            var company = await db.Companies.IgnoreQueryFilters()
                .FirstOrDefaultAsync(c => c.OrganizationId == orgId && (c.TallyCompanyName == name || c.Name == name), ct);
            if (company != null) return company;

            company = new Company
            {
                Id = DeterministicGuid($"{orgId:N}|{(string.IsNullOrWhiteSpace(tally.Guid) ? name.ToLowerInvariant() : tally.Guid)}"),
                OrganizationId = orgId,
                Name = name,
                TallyCompanyName = name,
                GSTNumber = string.Empty,
                Address = string.Empty,
                IsActive = true,
                CreatedAt = DateTimeOffset.UtcNow,
                UpdatedAt = DateTimeOffset.UtcNow
            };
            db.Companies.Add(company);
            await db.SaveChangesAsync(ct);
            _syncMonitor.AddLog($"Company \"{name}\" added to the database.", "SUCCESS", "ORCHESTRATOR");
            return company;
        }

        private async Task InitializeCacheAsync(Guid orgId)
        {
            using var scope = _scopeFactory.CreateScope();
            var cache = new MasterDataCache(scope.ServiceProvider.GetRequiredService<AppDbContext>());
            await cache.InitializeAsync(orgId);
            _cache = cache;
        }

        private async Task<int> CountLocalLedgersAsync(Guid orgId)
        {
            using var scope = _scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
            return await db.Ledgers.IgnoreQueryFilters().CountAsync(l => l.OrganizationId == orgId && !l.IsDeleted);
        }

        // ════════════════════════════════════════════════════════════════════════
        //  Vouchers
        // ════════════════════════════════════════════════════════════════════════

        private async Task SyncVouchersAsync(RunContext ctx, VoucherCursor cursor, DateTimeOffset? fromDate, DateTimeOffset? toDate, CancellationToken ct)
        {
            var mode = _syncMonitor.SyncMode ?? "Auto";
            var today = TallyValue.Day(DateTimeOffset.Now);
            var hasCursor = cursor.LastAlterId.HasValue;

            bool delta = mode.Equals("Delta", StringComparison.OrdinalIgnoreCase)
                ? hasCursor
                : !mode.Equals("Full", StringComparison.OrdinalIgnoreCase) && !fromDate.HasValue && hasCursor;

            if (mode.Equals("Delta", StringComparison.OrdinalIgnoreCase) && !hasCursor)
                AddLog(ctx.OrgId, ctx.RunId, "No earlier full sync for this company yet: doing a full sync first.", "INFO", "DECISION");

            _control.UpdateHeartbeat(ctx.OrgId, ctx.RunId, "Syncing Vouchers");

            if (delta)
            {
                await SyncChangesSinceAsync(ctx, cursor, ct);
                return;
            }

            var from = fromDate.HasValue ? TallyValue.Day(fromDate.Value) : ctx.BooksFrom;
            if (from < ctx.BooksFrom) from = ctx.BooksFrom; // Tally has nothing before its books begin
            var to = toDate.HasValue ? TallyValue.Day(toDate.Value) : today.AddDays(31); // include post-dated vouchers

            // Changes made while this sync runs carry a higher AlterID and are picked up next time.
            var startAlterId = ctx.Tally.AltVchId;

            AddLog(ctx.OrgId, ctx.RunId, $"Full voucher sync {from:dd-MMM-yyyy} to {to:dd-MMM-yyyy}.", "INFO", "DECISION");
            _syncMonitor.SetStage("Voucher Sync", $"{from:dd-MMM-yyyy} to {to:dd-MMM-yyyy}", 50, true);

            await ctx.Controller.RunAsync(ctx.OrgId, ctx.RunId, ctx.CompanyId, from, to,
                (result, window, token) => ProcessResultAsync(ctx, result, window, token), ct);

            // A full sync of the whole books leaves a cursor; later runs fetch only changes.
            if (from <= ctx.BooksFrom && to >= today)
            {
                cursor.LastAlterId = startAlterId > 0 ? startAlterId : Math.Max(cursor.LastAlterId ?? 0, ctx.MaxAlterSeen);
                cursor.LastIdScanAt = DateTimeOffset.UtcNow;
            }
        }

        private async Task SyncChangesSinceAsync(RunContext ctx, VoucherCursor cursor, CancellationToken ct)
        {
            var since = cursor.LastAlterId ?? 0;
            var target = ctx.Tally.AltVchId;
            var period = (From: ctx.BooksFrom, To: TallyValue.Day(DateTimeOffset.Now).AddDays(366));

            if (target > 0 && target < since)
            {
                AddLog(ctx.OrgId, ctx.RunId, $"Tally's voucher AlterID went back ({target} < {since}); the company was probably restored or rebuilt. Doing a full sync.", "WARNING", "DECISION");
                cursor.LastAlterId = null;
                await SyncVouchersAsync(ctx, cursor, null, null, ct);
                return;
            }

            if (target > 0 && target == since)
            {
                AddLog(ctx.OrgId, ctx.RunId, "No voucher changes in Tally since the last sync.", "INFO", "DECISION");
            }
            else
            {
                AddLog(ctx.OrgId, ctx.RunId, $"Fetching vouchers changed since AlterID {since}{(target > 0 ? $" (Tally is at {target})" : "")}.", "INFO", "DECISION");
                var lo = since;
                while (true)
                {
                    long? hi = target > 0 ? Math.Min(lo + AlterPageSize, target) : null;
                    var query = new VoucherQuery
                    {
                        From = period.From,
                        To = period.To,
                        FilterByDate = false,
                        AlterIdAbove = lo,
                        AlterIdAtMost = hi
                    };
                    _syncMonitor.SetStage("Voucher changes", query.ToString(), 60, true);
                    var result = await ctx.Controller.RunQueryAsync(ctx.OrgId, ctx.RunId, ctx.CompanyId, query, ct);
                    await ProcessResultAsync(ctx, result, null, ct);

                    if (hi == null || hi >= target) break;
                    lo = hi.Value;
                }
                cursor.LastAlterId = target > 0 ? target : Math.Max(since, ctx.MaxAlterSeen);
            }

            // Deletions leave no AlterID trail, so compare the full id list now and then.
            if (cursor.LastIdScanAt == null || DateTimeOffset.UtcNow - cursor.LastIdScanAt > IdScanInterval ||
                string.Equals(_syncMonitor.SyncMode, "Delta", StringComparison.OrdinalIgnoreCase) == false && _control.GetState(ctx.OrgId).Owner == SyncOwner.Manual)
            {
                await ReconcileIdsAsync(ctx, ct);
                cursor.LastIdScanAt = DateTimeOffset.UtcNow;
            }
        }

        /// <summary>
        /// Saves what Tally returned. With a window, vouchers saved earlier for those days that
        /// Tally no longer lists are removed (deleted in Tally).
        /// </summary>
        private async Task ProcessResultAsync(RunContext ctx, VoucherFetchResult result, VoucherQuery? window, CancellationToken ct)
        {
            // A long sync re-asks the gate now and then, so permission withdrawn mid-run
            // (e.g. a licence that expired) stops it before more is written.
            if (DateTimeOffset.UtcNow - _lastPermissionCheck >= SyncPermissionGateDefaults.RecheckInterval)
            {
                var permission = await AskPermissionAsync(ctx.OrgId, _currentOwner, ct);
                if (!permission.Allowed)
                {
                    LastBlockReason = permission.Reason ?? "not permitted";
                    throw new SyncBlockedException($"Sync blocked: {permission.Reason}");
                }
            }

            if (result.MaxAlterId > ctx.MaxAlterSeen) ctx.MaxAlterSeen = result.MaxAlterId;

            var ready = new List<Voucher>(result.Vouchers.Count);
            foreach (var v in result.Vouchers)
            {
                var masterId = result.MasterIdsByTallyId.GetValueOrDefault(v.TallyMasterId);
                var prepared = await PrepareVoucherForWriteAsync(ctx, v, masterId);
                if (prepared != null) ready.Add(prepared);
                else ctx.Rejected++;
            }

            foreach (var r in result.Rejected)
            {
                ctx.Rejected++;
                await AddToDeadLetterAsync(ctx, r.TallyMasterId, r.MasterId, r.Date, r.Reason, DeadLetterFailureType.ValidationError);
            }

            if (ready.Count > 0)
            {
                ctx.Saved += await ctx.Writer.WriteAsync(ctx.OrgId, ctx.RunId, ready, ct);
                await ResolveDeadLettersAsync(ctx, ready.Select(v => v.TallyMasterId).ToList());
            }

            if (window != null)
                await RemoveDeletedInWindowAsync(ctx, window, result.ListedIds, ct);
        }

        private async Task<Voucher?> PrepareVoucherForWriteAsync(RunContext ctx, Voucher voucher, long masterId)
        {
            if (_cache == null) throw new InvalidOperationException("Master cache not ready.");

            voucher.OrganizationId = ctx.OrgId;
            voucher.CompanyId = ctx.CompanyId;

            var typeName = voucher.VoucherType?.Name ?? "Journal";
            voucher.VoucherTypeId = _cache.GetVoucherTypeId(typeName);
            if (voucher.VoucherTypeId == Guid.Empty)
            {
                await AddToDeadLetterAsync(ctx, voucher.TallyMasterId, masterId, voucher.VoucherDate, $"Voucher type not synced yet: {typeName}", DeadLetterFailureType.MissingMaster);
                return null;
            }

            foreach (var le in voucher.LedgerEntries)
            {
                if (_cache.GetLedgerId(le.LedgerName) == Guid.Empty)
                {
                    await AddToDeadLetterAsync(ctx, voucher.TallyMasterId, masterId, voucher.VoucherDate, $"Ledger not synced yet: {le.LedgerName}", DeadLetterFailureType.MissingMaster);
                    return null;
                }
                le.OrganizationId = ctx.OrgId;
                le.LedgerGroup = _cache.GetLedgerGroup(le.LedgerName);
            }

            voucher.UpdatedAt = DateTimeOffset.UtcNow;
            voucher.SyncRunId = ctx.RunId;
            voucher.IsPresentInTally = true;
            return voucher;
        }

        private async Task RemoveDeletedInWindowAsync(RunContext ctx, VoucherQuery window, HashSet<string> listed, CancellationToken ct)
        {
            var local = await GetLocalVoucherIdsAsync(ctx, window.From, window.To);
            var missing = local.Where(id => !listed.Contains(id)).ToList();
            if (missing.Count == 0) return;

            // Safety: an empty or much shorter list from Tally is more likely a wrong company or
            // a closed period than mass deletion. Keep the data and say so.
            if (listed.Count == 0 && local.Count > 5)
            {
                AddLog(ctx.OrgId, ctx.RunId, $"Tally listed no vouchers for {window.From:dd-MMM-yyyy}–{window.To:dd-MMM-yyyy} but {local.Count} are saved; not removing them. Check the open company.", "WARNING", "DELETIONS");
                return;
            }
            if (missing.Count > 20 && missing.Count * 2 > local.Count)
            {
                AddLog(ctx.OrgId, ctx.RunId, $"{missing.Count} of {local.Count} saved vouchers for {window.From:dd-MMM-yyyy}–{window.To:dd-MMM-yyyy} are not in Tally; not removing that many automatically.", "WARNING", "DELETIONS");
                return;
            }

            await DeleteVouchersAsync(ctx, missing, $"{window.From:dd-MMM-yyyy}–{window.To:dd-MMM-yyyy}");
        }

        private async Task DeleteVouchersAsync(RunContext ctx, List<string> tallyIds, string where)
        {
            using var scope = _scopeFactory.CreateScope();
            var handler = scope.ServiceProvider.GetRequiredService<BulkInsertHandler>();
            var removed = await handler.DeleteVouchersAsync(ctx.OrgId, ctx.CompanyId, tallyIds);
            if (IsMongoMode && removed == 0) removed = tallyIds.Count; // Mongo-only copies
            ctx.Deleted += removed;
            AddLog(ctx.OrgId, ctx.RunId, $"Removed {tallyIds.Count} voucher(s) deleted in Tally ({where}).", "INFO", "DELETIONS");
        }

        /// <summary>
        /// Compares Tally's full voucher id list with the database: vouchers missing here are
        /// fetched, vouchers no longer in Tally are removed (with the same safety limits).
        /// </summary>
        private async Task ReconcileIdsAsync(RunContext ctx, CancellationToken ct)
        {
            _syncMonitor.SetStage("Checking for deleted vouchers", "Comparing Tally's voucher list with the database...", 85, true);
            var query = new VoucherQuery { From = ctx.BooksFrom, To = TallyValue.Day(DateTimeOffset.Now).AddDays(366), FilterByDate = false };
            var tallyIds = await ctx.Executor.ListVoucherIdsAsync(query, ct);
            _control.BumpProgress(ctx.OrgId, ctx.RunId, "Reconciling");

            var local = await GetLocalVoucherIdsAsync(ctx, null, null);
            var extra = local.Where(id => !tallyIds.ContainsKey(id)).ToList();
            var missing = tallyIds.Where(kv => !local.Contains(kv.Key) && kv.Value.MasterId > 0).Select(kv => kv.Value.MasterId).ToList();

            if (extra.Count > 0)
            {
                if (tallyIds.Count == 0 || (extra.Count > 20 && extra.Count * 2 > local.Count))
                    AddLog(ctx.OrgId, ctx.RunId, $"{extra.Count} of {local.Count} saved vouchers are not in Tally's list; not removing that many automatically. Check the open company.", "WARNING", "DELETIONS");
                else
                    await DeleteVouchersAsync(ctx, extra, "id check");
            }

            if (missing.Count > 0)
            {
                AddLog(ctx.OrgId, ctx.RunId, $"{missing.Count} voucher(s) in Tally are not in the database yet; fetching them.", "INFO", "RECON");
                await FetchByMasterIdsAsync(ctx, missing, ct);
            }
        }

        private async Task FetchByMasterIdsAsync(RunContext ctx, IReadOnlyCollection<long> masterIds, CancellationToken ct)
        {
            foreach (var batch in masterIds.Distinct().Chunk(ctx.Scheduler.MaxVouchersPerChunk))
            {
                var query = new VoucherQuery
                {
                    From = ctx.BooksFrom,
                    To = TallyValue.Day(DateTimeOffset.Now).AddDays(366),
                    FilterByDate = false,
                    MasterIds = batch
                };
                var result = await ctx.Controller.RunQueryAsync(ctx.OrgId, ctx.RunId, ctx.CompanyId, query, ct);
                await ProcessResultAsync(ctx, result, null, ct);
            }
        }

        /// <summary>Tally ids of the saved vouchers of this company, optionally for a date range.</summary>
        private async Task<HashSet<string>> GetLocalVoucherIdsAsync(RunContext ctx, DateTimeOffset? from, DateTimeOffset? to)
        {
            var ids = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var endExclusive = to?.AddDays(1);

            if (IsMongoMode)
            {
                var collection = _mongoService.GetDatabase().GetCollection<BsonDocument>("vouchers");
                var b = Builders<BsonDocument>.Filter;
                var filter = b.And(_mongoService.GetOrganizationFilter(), b.Eq("companyId", ctx.CompanyId.ToString()));
                if (from.HasValue) filter = b.And(filter, b.Gte("date", from.Value.UtcDateTime));
                if (endExclusive.HasValue) filter = b.And(filter, b.Lt("date", endExclusive.Value.UtcDateTime));
                var docs = await collection.Find(filter).Project(Builders<BsonDocument>.Projection.Include("TallyMasterId")).ToListAsync();
                foreach (var d in docs)
                {
                    var id = d.GetValue("TallyMasterId", BsonNull.Value);
                    if (id.IsString && id.AsString.Length > 0) ids.Add(id.AsString);
                }
                return ids;
            }

            using var scope = _scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
            var q = db.Vouchers.IgnoreQueryFilters().Where(v => v.CompanyId == ctx.CompanyId && !v.IsDeleted);
            if (from.HasValue) q = q.Where(v => v.VoucherDate >= from.Value);
            if (endExclusive.HasValue) q = q.Where(v => v.VoucherDate < endExclusive.Value);
            foreach (var id in await q.Select(v => v.TallyMasterId).ToListAsync())
                if (!string.IsNullOrEmpty(id)) ids.Add(id);
            return ids;
        }

        // ════════════════════════════════════════════════════════════════════════
        //  Dead letters (vouchers that could not be saved yet)
        // ════════════════════════════════════════════════════════════════════════

        private static string RefetchPayload(long masterId, DateTimeOffset date) =>
            $"REFETCH|{masterId}|{date:yyyyMMdd}";

        private async Task AddToDeadLetterAsync(RunContext ctx, string tallyId, long masterId, DateTimeOffset date, string reason, DeadLetterFailureType type)
        {
            try
            {
                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                var existing = await db.DeadLetters.IgnoreQueryFilters().FirstOrDefaultAsync(d =>
                    d.OrganizationId == ctx.OrgId && d.CompanyId == ctx.CompanyId && d.TallyMasterId == tallyId && !d.IsResolved);

                if (existing == null)
                {
                    db.DeadLetters.Add(new DeadLetter
                    {
                        Id = Guid.NewGuid(),
                        OrganizationId = ctx.OrgId,
                        CompanyId = ctx.CompanyId,
                        TallyMasterId = tallyId,
                        ErrorReason = reason,
                        PayloadXml = RefetchPayload(masterId, date),
                        DetectedAt = DateTimeOffset.UtcNow,
                        EntityType = "Voucher",
                        FailureType = type,
                        CreatedAt = DateTimeOffset.UtcNow,
                        UpdatedAt = DateTimeOffset.UtcNow
                    });
                }
                else
                {
                    existing.ErrorReason = reason;
                    existing.FailureType = type;
                    if (masterId > 0) existing.PayloadXml = RefetchPayload(masterId, date);
                    existing.UpdatedAt = DateTimeOffset.UtcNow;
                }
                await db.SaveChangesAsync();
                _syncMonitor.SkippedCount++;
                _syncMonitor.AddLog($"Voucher {tallyId} ({date:dd-MMM-yyyy}) queued for retry: {reason}", "WARNING", "VOUCHERS");
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Could not record dead letter for {Id}", tallyId);
            }
        }

        private async Task ResolveDeadLettersAsync(RunContext ctx, List<string> savedIds)
        {
            if (savedIds.Count == 0) return;
            using var scope = _scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
            foreach (var chunk in savedIds.Chunk(500))
            {
                var ids = chunk.ToList();
                var letters = await db.DeadLetters.IgnoreQueryFilters()
                    .Where(d => d.OrganizationId == ctx.OrgId && d.CompanyId == ctx.CompanyId && !d.IsResolved && ids.Contains(d.TallyMasterId))
                    .ToListAsync();
                foreach (var l in letters)
                {
                    l.IsResolved = true;
                    l.LastAttemptAt = DateTimeOffset.UtcNow;
                    l.UpdatedAt = DateTimeOffset.UtcNow;
                }
            }
            await db.SaveChangesAsync();
        }

        private async Task ReplayDeadLettersAsync(RunContext ctx, CancellationToken ct)
        {
            List<DeadLetter> pending;
            using (var scope = _scopeFactory.CreateScope())
            {
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                pending = await db.DeadLetters.IgnoreQueryFilters()
                    .Where(d => d.OrganizationId == ctx.OrgId && d.CompanyId == ctx.CompanyId && !d.IsResolved && d.RetryCount < 10)
                    .ToListAsync(ct);

                _syncMonitor.ReplayQueueSize = pending.Count;
                if (pending.Count == 0) return;

                foreach (var letter in pending)
                {
                    letter.RetryCount++;
                    letter.LastAttemptAt = DateTimeOffset.UtcNow;
                    // Letters from older versions carry no MASTERID; the date-range sync
                    // fetches those vouchers again anyway.
                    if (ParseRefetchMasterId(letter.PayloadXml) <= 0)
                    {
                        letter.IsResolved = true;
                        letter.ErrorReason += " (superseded: re-fetched by the regular sync)";
                    }
                }
                await db.SaveChangesAsync(ct);
            }

            var masterIds = pending.Select(l => ParseRefetchMasterId(l.PayloadXml)).Where(id => id > 0).ToList();
            if (masterIds.Count == 0) return;

            AddLog(ctx.OrgId, ctx.RunId, $"Retrying {masterIds.Count} voucher(s) that could not be saved before.", "INFO", "REPLAY");
            await FetchByMasterIdsAsync(ctx, masterIds, ct);
        }

        private static long ParseRefetchMasterId(string? payload)
        {
            if (string.IsNullOrEmpty(payload) || !payload.StartsWith("REFETCH|", StringComparison.Ordinal)) return 0;
            var parts = payload.Split('|');
            return parts.Length > 1 && long.TryParse(parts[1], out var id) ? id : 0;
        }

        /// <summary>Kept for older dead letters that stored the whole voucher XML.</summary>
        public async Task<bool> ProcessVoucherXmlAsync(Guid orgId, string xml)
        {
            try
            {
                var doc = TallyValue.LoadXml(xml);
                var element = doc?.Descendants("VOUCHER").FirstOrDefault();
                if (element == null) return false;

                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                var company = await db.Companies.IgnoreQueryFilters().FirstOrDefaultAsync(c => c.OrganizationId == orgId);
                if (company == null) return false;

                if (_cache == null) await InitializeCacheAsync(orgId);

                var voucher = _xmlParser.ParseVoucherEntity(element, orgId, company.Id);
                if (voucher == null) return false;
                voucher.VoucherTypeId = _cache!.GetVoucherTypeId(voucher.VoucherType?.Name ?? "Journal");
                if (voucher.VoucherTypeId == Guid.Empty || voucher.LedgerEntries.Any(le => _cache.GetLedgerId(le.LedgerName) == Guid.Empty))
                    return false;
                foreach (var le in voucher.LedgerEntries) le.LedgerGroup = _cache.GetLedgerGroup(le.LedgerName);

                var handler = scope.ServiceProvider.GetRequiredService<BulkInsertHandler>();
                await handler.BulkInsertVouchersAsync(new List<Voucher> { voucher });
                return true;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to process replayed voucher XML.");
                return false;
            }
        }

        /// <summary>Compares Tally's voucher ids with the database and repairs differences.</summary>
        public async Task RunReconciliationSyncAsync(Guid orgId, Guid runId, CancellationToken ct)
        {
            Guard(orgId, runId, ct);
            var ctx = await BuildRunContextAsync(orgId, runId, ct);
            if (ctx == null) return;
            await InitializeCacheAsync(orgId);
            await ReconcileIdsAsync(ctx, ct);
        }

        // ════════════════════════════════════════════════════════════════════════
        //  Cursor (where the last sync got to), per company
        // ════════════════════════════════════════════════════════════════════════

        private async Task<VoucherCursor> LoadCursorAsync(RunContext ctx)
        {
            var cursor = new VoucherCursor();
            try
            {
                if (IsMongoMode)
                {
                    var collection = _mongoService.GetDatabase().GetCollection<BsonDocument>(MongoCursorCollection);
                    var b = Builders<BsonDocument>.Filter;
                    var doc = await collection.Find(b.And(_mongoService.GetOrganizationFilter(), b.Eq("companyKey", ctx.CompanyId.ToString()))).FirstOrDefaultAsync();
                    if (doc != null)
                    {
                        if (doc.TryGetValue("lastAlterId", out var a) && a.IsNumeric) cursor.LastAlterId = a.ToInt64();
                        if (doc.TryGetValue("lastMasterAlterId", out var m) && m.IsNumeric) cursor.LastMasterAlterId = m.ToInt64();
                        if (doc.TryGetValue("lastIdScanAt", out var s) && s.IsValidDateTime) cursor.LastIdScanAt = new DateTimeOffset(s.ToUniversalTime(), TimeSpan.Zero);
                        if (doc.TryGetValue("schemaVersion", out var v) && v.IsNumeric && v.ToInt32() < SCHEMA_VERSION) cursor.LastAlterId = null;
                    }
                    return cursor;
                }

                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
                var meta = await db.SyncMetadataRecords.IgnoreQueryFilters().FirstOrDefaultAsync(m =>
                    m.OrganizationId == ctx.OrgId && m.CompanyId == ctx.CompanyId && m.EntityType == CursorEntity);
                if (meta != null && meta.SyncSchemaVersion >= SCHEMA_VERSION)
                {
                    if (long.TryParse(meta.LastAlterId, out var a)) cursor.LastAlterId = a;
                    if (long.TryParse(meta.LastVoucherMasterId, out var m)) cursor.LastMasterAlterId = m;
                    if (meta.LastSyncDate > DateTimeOffset.MinValue.AddYears(1)) cursor.LastIdScanAt = meta.LastSyncDate;
                    cursor.LastSuccessfulSync = meta.LastSuccessfulSync;
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Could not read the sync cursor; doing a full sync.");
            }
            return cursor;
        }

        private async Task SaveCursorAsync(RunContext ctx, VoucherCursor cursor)
        {
            _control.EnsureOwnership(ctx.OrgId, ctx.RunId);

            if (IsMongoMode)
            {
                var doc = new BsonDocument
                {
                    { "companyKey", ctx.CompanyId.ToString() },
                    { "companyName", ctx.Company.Name },
                    { "lastAlterId", cursor.LastAlterId.HasValue ? (BsonValue)cursor.LastAlterId.Value : BsonNull.Value },
                    { "lastMasterAlterId", cursor.LastMasterAlterId.HasValue ? (BsonValue)cursor.LastMasterAlterId.Value : BsonNull.Value },
                    { "lastIdScanAt", cursor.LastIdScanAt.HasValue ? (BsonValue)cursor.LastIdScanAt.Value.UtcDateTime : BsonNull.Value },
                    { "lastSuccessfulSync", DateTime.UtcNow },
                    { "schemaVersion", SCHEMA_VERSION }
                };
                await _mongoService.UpsertDocumentAsync(MongoCursorCollection, doc, "companyKey");
                return;
            }

            using var scope = _scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
            var meta = await db.SyncMetadataRecords.IgnoreQueryFilters().FirstOrDefaultAsync(m =>
                m.OrganizationId == ctx.OrgId && m.CompanyId == ctx.CompanyId && m.EntityType == CursorEntity);
            if (meta == null)
            {
                meta = new SyncMetadata
                {
                    Id = Guid.NewGuid(),
                    OrganizationId = ctx.OrgId,
                    CompanyId = ctx.CompanyId,
                    EntityType = CursorEntity,
                    CreatedAt = DateTimeOffset.UtcNow
                };
                db.SyncMetadataRecords.Add(meta);
            }

            meta.LastAlterId = cursor.LastAlterId?.ToString();
            meta.LastVoucherMasterId = cursor.LastMasterAlterId?.ToString();   // master AlterID
            meta.LastSyncDate = cursor.LastIdScanAt ?? DateTimeOffset.MinValue;  // last full id check
            meta.LastSuccessfulSync = cursor.LastSuccessfulSync ?? DateTimeOffset.UtcNow;
            meta.LastModified = DateTimeOffset.UtcNow;
            meta.RecordsSyncedInLastRun = ctx.Saved;
            meta.SyncSchemaVersion = SCHEMA_VERSION;
            meta.LastError = null;
            meta.UpdatedAt = DateTimeOffset.UtcNow;
            await db.SaveChangesAsync();
        }

        // ════════════════════════════════════════════════════════════════════════
        //  Continuous background sync
        // ════════════════════════════════════════════════════════════════════════

        public void StartContinuousSync(Guid orgId, IEnumerable<string>? selectedCollections = null, int intervalMinutes = 5)
        {
            if (_continuousSyncCts != null) return;
            _continuousSyncCts = new CancellationTokenSource();
            var token = _continuousSyncCts.Token;
            _ = Task.Run(async () =>
            {
                while (!token.IsCancellationRequested)
                {
                    try
                    {
                        await RunSyncCycleInternalAsync(Guid.NewGuid(), token, null, null, selectedCollections, SyncOwner.HostedService);
                        await Task.Delay(TimeSpan.FromMinutes(Math.Max(1, intervalMinutes)), token);
                    }
                    catch (OperationCanceledException) { break; }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Background sync error");
                        try { await Task.Delay(TimeSpan.FromMinutes(2), token); } catch (OperationCanceledException) { break; }
                    }
                }
            }, token);
            _syncMonitor.AddLog($"Continuous background sync enabled (every {intervalMinutes} min).", "SUCCESS", "DAEMON");
        }

        public void StopContinuousSync()
        {
            _continuousSyncCts?.Cancel();
            _continuousSyncCts = null;
            _syncMonitor.AddLog("Continuous background sync stopped.", "INFO", "DAEMON");
        }

        // ════════════════════════════════════════════════════════════════════════
        //  Helpers
        // ════════════════════════════════════════════════════════════════════════

        private void AddLog(Guid orgId, Guid runId, string message, string status = "INFO", string category = "ORCHESTRATOR")
        {
            var prefix = $"[Run:{runId.ToString()[..8]}] ";
            _syncMonitor.AddLog(prefix + message, status, category);
        }

        private void Guard(Guid orgId, Guid runId, CancellationToken ct)
        {
            _control.EnsureOwnership(orgId, runId);
            ct.ThrowIfCancellationRequested();
        }

        /// <summary>Asks the gate; an exception from it counts as "blocked" (never fail open).</summary>
        private async Task<SyncPermission> AskPermissionAsync(Guid orgId, SyncOwner owner, CancellationToken ct)
        {
            SyncPermission permission;
            try
            {
                permission = await _permissionGate.CheckAsync(orgId, owner, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Sync permission check failed");
                permission = SyncPermission.Block("the licence could not be checked.");
            }

            _lastPermissionCheck = DateTimeOffset.UtcNow;
            if (permission.Allowed && permission.WouldBlock)
                _syncMonitor.AddLog($"Licence check would block this sync once enforcement is on: {permission.Reason}", "WARNING", "LICENCE");
            if (!permission.Allowed)
                _syncMonitor.AddLog($"Sync blocked: {permission.Reason}", "ERROR", "LICENCE");
            return permission;
        }

        private static Guid DeterministicGuid(string input)
        {
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(input));
            var bytes = new byte[16];
            Array.Copy(hash, bytes, 16);
            bytes[6] = (byte)((bytes[6] & 0x0F) | 0x50);
            bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80);
            return new Guid(bytes);
        }
    }
}
