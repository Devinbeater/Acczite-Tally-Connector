using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Acczite20.Infrastructure;
using Acczite20.Models;
using Microsoft.Extensions.DependencyInjection;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Saves synced vouchers through <see cref="BulkInsertHandler"/> in batches. Each batch
    /// replaces any earlier copy of the same vouchers, so re-syncing never duplicates them.
    /// In MongoDB mode the handler writes the vouchers to MongoDB itself.
    /// </summary>
    public sealed class VoucherSyncDbWriter
    {
        private readonly Guid _orgId;
        private readonly IServiceScopeFactory _scopeFactory;
        private readonly SyncStateMonitor _syncMonitor;
        private readonly VoucherSyncProgressAggregator _progress;
        private readonly ISyncControlService _syncControl;
        private readonly int _batchSize;
        private readonly System.Diagnostics.Stopwatch _runStopwatch;

        public VoucherSyncDbWriter(
            Guid orgId,
            IServiceScopeFactory scopeFactory,
            SyncStateMonitor syncMonitor,
            VoucherSyncProgressAggregator progress,
            System.Diagnostics.Stopwatch runStopwatch,
            IMongoProjector projector,
            ISyncControlService syncControl,
            int batchSize = 200)
        {
            _orgId = orgId;
            _scopeFactory = scopeFactory;
            _syncMonitor = syncMonitor;
            _progress = progress;
            _runStopwatch = runStopwatch;
            _syncControl = syncControl;
            _batchSize = Math.Clamp(batchSize, 25, 1000);
        }

        /// <summary>Writes the vouchers and returns how many were saved.</summary>
        public async Task<int> WriteAsync(Guid orgId, Guid runId, IReadOnlyList<Voucher> vouchers, CancellationToken ct)
        {
            if (vouchers.Count == 0) return 0;

            using var scope = _scopeFactory.CreateScope();
            var handler = scope.ServiceProvider.GetRequiredService<BulkInsertHandler>();

            var written = 0;
            foreach (var batch in vouchers.Chunk(_batchSize))
            {
                _syncControl.EnsureOwnership(orgId, runId);
                ct.ThrowIfCancellationRequested();
                _syncControl.BumpProgress(orgId, runId, $"Saving {batch.Length} vouchers");

                var list = batch.ToList();
                var sw = System.Diagnostics.Stopwatch.StartNew();
                await handler.BulkInsertVouchersAsync(list);
                sw.Stop();

                written += list.Count;
                _progress.RecordWritten(list.Count);
                _syncMonitor.RecordInsertedBatch(
                    list.Count,
                    list.Sum(v => v.LedgerEntries?.Count ?? 0),
                    list.Sum(v => v.InventoryAllocations?.Count ?? 0),
                    list.Sum(v => v.BillAllocations?.Count ?? 0),
                    _runStopwatch.Elapsed.TotalSeconds);

                var snapshot = _progress.Snapshot();
                _syncMonitor.SetStage("Writing vouchers",
                    $"Saved {snapshot.Written:N0} vouchers. Last batch {list.Count:N0} in {sw.Elapsed.TotalMilliseconds:N0} ms.", 72, false);
            }
            return written;
        }

        /// <summary>Channel-based variant kept for older callers.</summary>
        public async Task RunAsync(Guid orgId, Guid runId, ChannelReader<Voucher> reader, CancellationToken ct)
        {
            var buffer = new List<Voucher>();
            await foreach (var voucher in reader.ReadAllAsync(ct))
            {
                buffer.Add(voucher);
                if (buffer.Count >= _batchSize)
                {
                    await WriteAsync(orgId, runId, buffer, ct);
                    buffer.Clear();
                }
            }
            if (buffer.Count > 0) await WriteAsync(orgId, runId, buffer, ct);
        }
    }
}
