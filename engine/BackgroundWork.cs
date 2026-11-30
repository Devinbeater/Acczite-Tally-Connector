using Acczite.Engine.Licensing;
using Acczite20.Services;
using Acczite20.Services.Sync;

namespace Acczite.Engine;

/// <summary>
/// Starts the long-running loops the WPF app started after login:
/// the background sync service and the Mongo projector queues.
/// </summary>
public sealed class BackgroundWork
{
    private readonly IServiceProvider _services;
    private readonly IHostApplicationLifetime _lifetime;
    private readonly ILogger<BackgroundWork> _log;
    private int _started;

    public BackgroundWork(IServiceProvider services, IHostApplicationLifetime lifetime, ILogger<BackgroundWork> log)
    {
        _services = services;
        _lifetime = lifetime;
        _log = log;
    }

    public void EnsureStarted()
    {
        if (Interlocked.Exchange(ref _started, 1) == 1) return;

        var stopping = _lifetime.ApplicationStopping;
        try
        {
            var sync = _services.GetRequiredService<TallySyncHostedService>();
            _ = sync.StartAsync(stopping);

            var projector = _services.GetRequiredService<IMongoProjector>();
            _ = Observe(projector.ProcessQueueAsync(stopping), "Mongo projector queue");
            _ = Observe(projector.DrainFallbackQueueAsync(stopping), "Mongo fallback drainer");
            _ = Observe(StopBackgroundSyncWhenLicenceExpiresAsync(stopping), "Licence watch");
        }
        catch (Exception ex)
        {
            _log.LogError(ex, "Failed to start background work");
        }
    }

    /// <summary>
    /// The background sync loop only looks at the "continuous" switch, so when the licence does not
    /// allow syncing this turns that switch off (and keeps it off) rather than relying on each caller.
    /// Once the sync core's permission gate is wired in, every background cycle asks the licence
    /// itself and this watcher becomes a second line of defence.
    /// </summary>
    private async Task StopBackgroundSyncWhenLicenceExpiresAsync(CancellationToken ct)
    {
        var control = _services.GetRequiredService<ISyncControlService>();
        var monitor = _services.GetRequiredService<SyncStateMonitor>();
        var licence = _services.GetRequiredService<LicenceService>();
        while (!ct.IsCancellationRequested)
        {
            var session = SessionManager.Instance;
            if (session.OrganizationId != Guid.Empty && session.IsAuthenticated)
            {
                var decision = licence.Current;
                var state = control.GetState(session.OrganizationId);
                if (!decision.SyncAllowed && state.IsContinuous)
                {
                    state.IsContinuous = false;
                    monitor.AddLog($"Background sync switched off: {decision.BlockMessage}", "WARNING", "LICENCE");
                    _services.GetRequiredService<MonitorBridge>().MarkDirty();
                }
            }
            await Task.Delay(TimeSpan.FromSeconds(15), ct);
        }
    }

    private async Task Observe(Task task, string name)
    {
        try { await task; }
        catch (OperationCanceledException) { }
        catch (Exception ex) { _log.LogError(ex, "{Name} stopped unexpectedly", name); }
    }
}

/// <summary>Outcome of asking <see cref="SyncRunner"/> to start. LicenceBlocked separates a licence refusal (HTTP 402) from other refusals.</summary>
public sealed record SyncStartResult(bool Started, Guid RunId, string? Reason, bool LicenceBlocked = false, string? LicenceStatus = null);

public sealed record SyncStartRequest(DateTimeOffset? FromDate, DateTimeOffset? ToDate, string? Mode, List<string>? Collections, int? BatchSize = null);

/// <summary>Runs a manual sync off the request thread and reports the outcome as an event.</summary>
public sealed class SyncRunner
{
    private readonly IServiceScopeFactory _scopes;
    private readonly SyncStateMonitor _monitor;
    private readonly ISyncControlService _control;
    private readonly EventHub _hub;
    private readonly ILogger<SyncRunner> _log;
    private readonly LicenceService _licence;
    private readonly object _gate = new();
    private CancellationTokenSource? _cts;
    private Task? _current;

    public SyncRunner(IServiceScopeFactory scopes, SyncStateMonitor monitor, ISyncControlService control, EventHub hub, ILogger<SyncRunner> log, LicenceService licence)
    {
        _licence = licence;
        _scopes = scopes;
        _monitor = monitor;
        _control = control;
        _hub = hub;
        _log = log;
    }

    public SyncStartResult Start(SyncStartRequest request)
    {
        var session = SessionManager.Instance;
        var orgId = session.OrganizationId;
        if (orgId == Guid.Empty && string.IsNullOrWhiteSpace(session.OrganizationObjectId))
            return new(false, Guid.Empty, "Please select a valid organization before starting a synchronization.");

        // Every manual sync goes through here, whichever screen or endpoint asked for it,
        // so this is where the licence is enforced for manual starts.
        var licence = _licence.Current;
        if (!licence.SyncAllowed)
            return new(false, Guid.Empty, licence.BlockMessage, LicenceBlocked: true, LicenceStatus: licence.Status);
        if (licence.WouldBlock)
        {
            // The sync log is cleared when a run starts, so this also goes to the engine log.
            // Once the sync core's permission gate is wired in, each run logs it itself.
            const string note = "The licence could not be verified. Syncing continues because enforcement is off; it would be blocked once enforcement is on.";
            _log.LogWarning(note);
            _monitor.AddLog(note, "WARNING", "LICENCE");
        }

        lock (_gate)
        {
            if (_monitor.IsSyncing || _current is { IsCompleted: false })
                return new(false, Guid.Empty, "A synchronization is already running.");

            var runId = Guid.NewGuid();
            _monitor.SyncMode = request.Mode switch
            {
                "Full" => "Full",
                "Delta" => "Delta",
                "Safe" => "Safe",
                _ => "Auto"
            };
            _monitor.BatchSize = Math.Clamp(request.BatchSize ?? 150, 1, 1000);

            _cts?.Dispose();
            _cts = new CancellationTokenSource();
            var token = _cts.Token;
            _current = Task.Run(() => RunAsync(orgId, runId, request, token));
            return new(true, runId, null);
        }
    }

    private async Task RunAsync(Guid orgId, Guid runId, SyncStartRequest request, CancellationToken ct)
    {
        string outcome;
        string? message = null;
        try
        {
            await using var scope = _scopes.CreateAsyncScope();
            var orchestrator = scope.ServiceProvider.GetRequiredService<TallySyncOrchestrator>();
            var result = await orchestrator.RunFullSyncAsync(orgId, request.FromDate, request.ToDate, ct, request.Collections ?? new List<string>(), runId: runId);

            if (result == SyncRunResult.Ignored)
            {
                outcome = "ignored";
                message = _control.GetState(orgId).Owner == SyncOwner.HostedService
                    ? "Background sync is currently processing. Please wait for it to finish or stop it."
                    : "A synchronization cycle is already running for this organization.";
            }
            else if (result == SyncRunResult.Failed || string.Equals(_monitor.CurrentStage, "Sync failed", StringComparison.OrdinalIgnoreCase))
            {
                outcome = "failed";
                message = !string.IsNullOrWhiteSpace(_monitor.FailureReason) ? _monitor.FailureReason
                    : !string.IsNullOrWhiteSpace(_monitor.CurrentStageDetail) ? _monitor.CurrentStageDetail
                    : "Tally connection failed or sync error.";
            }
            else if (result == SyncRunResult.Cancelled || string.Equals(_monitor.CurrentStage, "Sync cancelled", StringComparison.OrdinalIgnoreCase))
            {
                outcome = "cancelled";
                message = "Synchronization was cancelled before completion.";
            }
            else if (_monitor.FetchedCount > 0 || _monitor.SavedCount > 0 || _monitor.TotalRecordsSynced > 0)
            {
                outcome = "completed";
            }
            else
            {
                outcome = "empty";
                message = "Tally reported no new records to sync for this range.";
            }
        }
        catch (OperationCanceledException)
        {
            outcome = "cancelled";
            message = "Synchronization was cancelled before completion.";
        }
        catch (Exception ex)
        {
            _log.LogError(ex, "Manual sync {RunId} failed", runId);
            outcome = "error";
            message = DbProbe.Sanitize(ex.Message);
        }

        _monitor.LastBackgroundSync = DateTime.Now;
        _hub.Publish("sync.finished", new
        {
            runId,
            outcome,
            message,
            totalRecordsSynced = _monitor.TotalRecordsSynced,
            vouchersPerSecond = Math.Round(_monitor.VouchersPerSecond, 1)
        });
    }


    public void Cancel()
    {
        lock (_gate) { try { _cts?.Cancel(); } catch (ObjectDisposedException) { } }
        var orgId = SessionManager.Instance.OrganizationId;
        if (orgId != Guid.Empty) _control.CancelSync(orgId);
    }
}
