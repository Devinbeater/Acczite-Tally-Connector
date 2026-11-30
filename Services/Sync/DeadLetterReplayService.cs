using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Acczite20.Data;
using Acczite20.Models;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Vouchers that could not be saved (a ledger or voucher type not synced yet, lines that
    /// did not balance, lines missing from Tally's answer) wait here. Every sync fetches them
    /// again from Tally by MASTERID after the masters are updated; this service starts that
    /// retry on its own when asked.
    /// </summary>
    public class DeadLetterReplayService
    {
        private readonly AppDbContext _context;
        private readonly IServiceScopeFactory _scopeFactory;
        private readonly ILogger<DeadLetterReplayService> _log;
        private readonly SyncStateMonitor _syncMonitor;

        public DeadLetterReplayService(
            AppDbContext context,
            IServiceScopeFactory scopeFactory,
            SyncStateMonitor syncMonitor,
            ILogger<DeadLetterReplayService> log)
        {
            _context = context;
            _scopeFactory = scopeFactory;
            _syncMonitor = syncMonitor;
            _log = log;
        }

        /// <summary>How many vouchers are waiting for a retry.</summary>
        public async Task<int> CountPendingAsync(Guid orgId, CancellationToken ct = default)
        {
            var count = await _context.DeadLetters.IgnoreQueryFilters()
                .CountAsync(d => d.OrganizationId == orgId && !d.IsResolved && d.RetryCount < 10, ct);
            _syncMonitor.ReplayQueueSize = count;
            return count;
        }

        /// <summary>
        /// Retries the waiting vouchers now. Runs as a short sync of its own (so it cannot
        /// overlap a running sync); does nothing when the queue is empty.
        /// </summary>
        public async Task ReplayAsync(Guid orgId, CancellationToken ct = default)
        {
            if (await CountPendingAsync(orgId, ct) == 0) return;

            _log.LogInformation("Retrying dead-lettered vouchers for {Org}", orgId);
            using var scope = _scopeFactory.CreateScope();
            var orchestrator = scope.ServiceProvider.GetRequiredService<TallySyncOrchestrator>();
            var result = await orchestrator.ReplayDeadLettersOnlyAsync(ct);
            if (result == SyncRunResult.Ignored)
                _syncMonitor.AddLog("A sync is running; the waiting vouchers will be retried by it.", "INFO", "REPLAY");
        }
    }
}
