using System.Collections.Concurrent;
using System.ComponentModel;
using System.Threading.Channels;
using Acczite20.Services;
using Acczite20.Services.Sync;

namespace Acczite.Engine;

public sealed record EngineEvent(string Type, object? Data);

/// <summary>In-process fan-out of engine events to every connected UI (server-sent events).</summary>
public sealed class EventHub
{
    private readonly ConcurrentDictionary<Guid, Channel<EngineEvent>> _subscribers = new();

    public void Publish(string type, object? data = null)
    {
        var ev = new EngineEvent(type, data);
        foreach (var channel in _subscribers.Values) channel.Writer.TryWrite(ev);
    }

    public (Guid Id, ChannelReader<EngineEvent> Reader) Subscribe()
    {
        var channel = Channel.CreateBounded<EngineEvent>(new BoundedChannelOptions(2000)
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = true
        });
        var id = Guid.NewGuid();
        _subscribers[id] = channel;
        return (id, channel.Reader);
    }

    public void Unsubscribe(Guid id)
    {
        if (_subscribers.TryRemove(id, out var channel)) channel.Writer.TryComplete();
    }
}

/// <summary>
/// Turns the sync monitor's property changes and log lines into hub events.
/// State changes are coalesced so a busy sync cannot flood the UI.
/// </summary>
public sealed class MonitorBridge : IDisposable
{
    private readonly SyncStateMonitor _monitor;
    private readonly EventHub _hub;
    private readonly ISyncControlService _control;
    private readonly Timer _timer;
    private int _dirty = 1;
    private int _ticksSincePing;

    public MonitorBridge(SyncStateMonitor monitor, EventHub hub, ISyncControlService control)
    {
        _monitor = monitor;
        _hub = hub;
        _control = control;
        _monitor.PropertyChanged += OnPropertyChanged;
        _monitor.LogAdded += OnLogAdded;
        _timer = new Timer(Tick, null, TimeSpan.FromMilliseconds(250), TimeSpan.FromMilliseconds(250));
    }

    private void OnPropertyChanged(object? sender, PropertyChangedEventArgs e) => Interlocked.Exchange(ref _dirty, 1);

    private void OnLogAdded(SyncLogViewModel entry) => _hub.Publish("log", LogDto(entry));

    public void MarkDirty() => Interlocked.Exchange(ref _dirty, 1);

    private void Tick(object? _)
    {
        try
        {
            if (Interlocked.Exchange(ref _dirty, 0) == 1) _hub.Publish("state", Capture());
            if (++_ticksSincePing >= 60) { _ticksSincePing = 0; _hub.Publish("ping"); }
        }
        catch { /* never let a timer callback take the process down */ }
    }

    public static object LogDto(SyncLogViewModel l) => new
    {
        timestamp = l.Timestamp,
        message = l.Message,
        level = l.Level,
        module = l.Module
    };

    public object Capture()
    {
        var m = _monitor;
        var session = SessionManager.Instance;
        var orgId = session.OrganizationId;
        SyncState? control = orgId != Guid.Empty ? _control.GetState(orgId) : null;

        return new
        {
            status = m.Status.ToString(),
            isSyncing = m.IsSyncing,
            isPaused = m.IsPaused,
            failureReason = m.FailureReason,
            currentStage = m.CurrentStage,
            currentStageDetail = m.CurrentStageDetail,
            progressPercent = m.ProgressPercent,
            isProgressIndeterminate = m.IsProgressIndeterminate,
            progressCaption = m.ProgressCaption,
            fetchedCount = m.FetchedCount,
            savedCount = m.SavedCount,
            skippedCount = m.SkippedCount,
            totalErrors = m.TotalErrors,
            totalRecordsSynced = m.TotalRecordsSynced,
            vouchersPerSecond = Math.Round(m.VouchersPerSecond, 1),
            memoryUsage = m.MemoryUsage,
            syncMode = m.SyncMode,
            batchSize = m.BatchSize,
            currentBatchVouchers = m.CurrentBatchVouchers,
            interBatchDelayMs = m.InterBatchDelayMs,
            liveWindowHours = m.LiveWindowHours,
            liveDelayMs = m.LiveDelayMs,
            liveRetries = m.LiveRetries,
            tallyHealth = m.TallyHealth,
            isTallyConnected = m.IsTallyConnected || session.IsTallyConnected,
            isMongoConnected = m.IsMongoConnected,
            mongoQueueDepth = m.MongoQueueDepth,
            lastMongoProjectedAt = m.LastMongoProjectedAt,
            mongoProjectionLagMs = m.MongoProjectionLagMs,
            replayQueueSize = m.ReplayQueueSize,
            lastBackgroundSync = m.LastBackgroundSync,
            lastSyncTime = m.LastSyncTime,
            checkpointStatus = m.CheckpointStatus,
            lastBatchSummary = m.LastBatchSummary,
            circuitOpen = TallyXmlService.IsCircuitOpen(),
            circuitCooldownSeconds = TallyXmlService.CircuitCooldownRemaining(),
            lifecycle = control?.Status.ToString() ?? "Idle",
            owner = control?.Owner.ToString() ?? "None",
            isContinuous = control?.IsContinuous ?? false,
            entities = m.EntitySyncDetails.Select(e => new
            {
                entityName = e.EntityName,
                lastSync = e.LastSync,
                recordsSynced = e.RecordsSynced,
                syncStatus = e.SyncStatus
            }).ToList(),
            deadLetters = m.DeadLetterQueue.Select(d => new
            {
                tallyMasterId = d.TallyMasterId,
                reference = d.Reference,
                error = d.Error,
                timestamp = d.Timestamp
            }).ToList()
        };
    }

    public void Dispose()
    {
        _timer.Dispose();
        _monitor.PropertyChanged -= OnPropertyChanged;
        _monitor.LogAdded -= OnLogAdded;
    }
}
