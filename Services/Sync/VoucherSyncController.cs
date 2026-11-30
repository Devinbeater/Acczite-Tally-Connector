using System;
using System.Threading;
using System.Threading.Tasks;
using Acczite20.Models;
using Acczite20.Services;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Thrown when a window holds more vouchers than the density limit. The scheduler has
    /// already halved the window; the same start date is retried.
    /// </summary>
    public sealed class ChunkOverloadedException : Exception
    {
        public int VoucherCount { get; }
        public int Limit { get; }

        public ChunkOverloadedException(int count, int limit, TimeSpan newWindow)
            : base($"Window has {count} vouchers (limit {limit}). Retrying with {newWindow.TotalDays:0} day(s).")
        {
            VoucherCount = count;
            Limit = limit;
        }
    }

    /// <summary>
    /// Walks a date range window by window (whole days), fetching each window from Tally and
    /// handing the result to the caller. Network trouble is retried a few times with growing
    /// pauses; a refusal from Tally (wrong company, bad request) stops the run at once.
    /// </summary>
    public sealed class VoucherSyncController
    {
        // Tally on this PC: about a minute of retries. Tally over a network (VCC port forward,
        // VPN, hosted server): about seven minutes, so an internet blip does not end a long sync.
        private static readonly TimeSpan[] LocalRetryDelays =
        {
            TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(45)
        };
        private static readonly TimeSpan[] RemoteRetryDelays =
        {
            TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(60),
            TimeSpan.FromSeconds(120), TimeSpan.FromSeconds(180)
        };

        private static TimeSpan[] RetryDelays => TallyXmlService.IsLocalTally ? LocalRetryDelays : RemoteRetryDelays;

        private readonly VoucherSyncChunkScheduler _scheduler;
        private readonly TallyVoucherRequestExecutor _executor;
        private readonly SyncStateMonitor _syncMonitor;
        private readonly TallyXmlService _tallyService;
        private readonly ISyncControlService _syncControl;

        public VoucherSyncController(
            VoucherSyncChunkScheduler scheduler,
            TallyVoucherRequestExecutor executor,
            SyncStateMonitor syncMonitor,
            TallyXmlService tallyService,
            ISyncControlService syncControl)
        {
            _scheduler = scheduler;
            _executor = executor;
            _syncMonitor = syncMonitor;
            _tallyService = tallyService;
            _syncControl = syncControl;
        }

        /// <summary>Fetches every day from <paramref name="from"/> to <paramref name="to"/> (inclusive).</summary>
        public async Task RunAsync(
            Guid orgId,
            Guid runId,
            Guid companyId,
            DateTimeOffset from,
            DateTimeOffset to,
            Func<VoucherFetchResult, VoucherQuery, CancellationToken, Task> onWindowAsync,
            CancellationToken ct)
        {
            var current = TallyValue.Day(from);
            var last = TallyValue.Day(to);
            if (current > last) return;

            while (current <= last)
            {
                await WaitIfPausedAsync(orgId, ct);

                var windowEnd = current.AddDays(_scheduler.WindowDays - 1);
                if (windowEnd > last) windowEnd = last;

                var query = new VoucherQuery { From = current, To = windowEnd, FilterByDate = true };
                _syncMonitor.LiveWindowHours = (windowEnd - current).TotalHours + 24;
                _syncMonitor.SetStage("Streaming vouchers",
                    $"{current:dd-MMM-yyyy} to {windowEnd:dd-MMM-yyyy} ({_scheduler.WindowDays} day window).", 60, true);

                var result = await FetchWithRetryAsync(orgId, runId, companyId, query, allowShrink: true, ct);
                if (result == null) continue; // window was too dense: retry the same start, smaller

                await onWindowAsync(result, query, ct);
                _syncControl.BumpProgress(orgId, runId, $"Processing {current:yyyy-MM-dd}");

                current = windowEnd.AddDays(1);
            }
        }

        /// <summary>Fetches one fixed query (an AlterID page or a list of ids). No shrinking.</summary>
        public async Task<VoucherFetchResult> RunQueryAsync(Guid orgId, Guid runId, Guid companyId, VoucherQuery query, CancellationToken ct)
        {
            await WaitIfPausedAsync(orgId, ct);
            var result = await FetchWithRetryAsync(orgId, runId, companyId, query, allowShrink: false, ct);
            _syncControl.BumpProgress(orgId, runId, "Processing changes");
            return result!;
        }

        private async Task<VoucherFetchResult?> FetchWithRetryAsync(Guid orgId, Guid runId, Guid companyId,
            VoucherQuery query, bool allowShrink, CancellationToken ct)
        {
            for (int attempt = 0; ; attempt++)
            {
                _syncControl.EnsureOwnership(orgId, runId);
                ct.ThrowIfCancellationRequested();

                var metrics = new VoucherChunkExecutionMetrics();
                try
                {
                    var result = await _executor.FetchAsync(orgId, runId, companyId, query, metrics, allowShrink, ct);
                    _syncMonitor.LiveRetries = attempt;
                    return result;
                }
                catch (ChunkOverloadedException ex)
                {
                    _syncMonitor.AddLog(ex.Message, "INFO", "THROTTLE");
                    return null;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex) when (IsTransient(ex) && attempt < RetryDelays.Length)
                {
                    var delays = RetryDelays;
                    _syncMonitor.LiveRetries = attempt + 1;
                    if (attempt >= 1)
                    {
                        // Smaller requests while Tally struggles; the window grows back once it
                        // answers normally (Safe mode, chosen by the user, stays at one day).
                        _scheduler.ReduceVoucherCapAndWindow();
                        _syncMonitor.AddLog($"Repeated Tally errors: smaller requests for now ({_scheduler.WindowDays} day window, {_scheduler.MaxVouchersPerChunk} vouchers per batch).", "WARNING", "SCHEDULER");
                    }
                    var delay = delays[attempt];
                    _syncMonitor.AddLog($"Tally request failed for {query}: {ex.Message} Retrying in {delay.TotalSeconds:0}s ({attempt + 1}/{delays.Length}).", "WARNING", "SCHEDULER");
                    _syncControl.BumpProgress(orgId, runId, $"Waiting to retry Tally ({attempt + 1}/{delays.Length})");
                    await Task.Delay(delay, ct);

                    // We have just waited: let the retry actually reach Tally instead of being
                    // stopped by our own circuit breaker, which opened on the same failures.
                    if (TallyXmlService.IsCircuitOpen())
                        _tallyService.ResetThrottle();
                }
            }
        }

        private static bool IsTransient(Exception ex) => ex switch
        {
            TallyRequestException tre => tre.Transient,
            System.Net.Http.HttpRequestException => true,
            System.IO.IOException => true,
            TimeoutException => true,
            OperationCanceledException => true, // a request timeout (the caller's token is checked first)
            _ => false
        };

        private async Task WaitIfPausedAsync(Guid orgId, CancellationToken ct)
        {
            var state = _syncControl.GetState(orgId);
            if (state.IsPaused)
            {
                _syncMonitor.SetStage("Paused", "Sync is paused. Click Resume to continue.", _syncMonitor.ProgressPercent, false);
            }
            await state.PauseGate.WaitAsync(ct);
            state.PauseGate.Release();
        }
    }
}
