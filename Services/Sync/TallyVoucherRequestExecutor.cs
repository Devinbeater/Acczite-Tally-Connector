using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using System.Xml.Linq;
using Acczite20.Models;
using Acczite20.Services;

namespace Acczite20.Services.Sync
{
    /// <summary>A voucher Tally listed but that could not be used, and why.</summary>
    public sealed record RejectedVoucher(string TallyMasterId, long MasterId, DateTimeOffset Date, string Reason);

    /// <summary>What Tally returned for one request window.</summary>
    public sealed class VoucherFetchResult
    {
        /// <summary>Complete vouchers (header + lines) that balance.</summary>
        public List<Voucher> Vouchers { get; } = new();
        /// <summary>Every voucher id Tally listed for the window, used to find deletions.</summary>
        public HashSet<string> ListedIds { get; } = new(StringComparer.OrdinalIgnoreCase);
        /// <summary>Tally's MASTERID for each listed voucher, used to fetch it again later.</summary>
        public Dictionary<string, long> MasterIdsByTallyId { get; } = new(StringComparer.OrdinalIgnoreCase);
        public List<RejectedVoucher> Rejected { get; } = new();
        public long MaxAlterId { get; set; }
    }

    /// <summary>
    /// Fetches vouchers from Tally in three light requests per batch instead of one huge one:
    ///   1. headers for the window (ids, date, number, type, flags);
    ///   2. ledger lines for up to N vouchers, by exact MASTERID;
    ///   3. stock lines for the same N vouchers.
    /// Each request is fully read and closed before the next one is sent, because Tally
    /// serves one request at a time.
    /// </summary>
    public sealed class TallyVoucherRequestExecutor
    {
        private readonly TallyXmlService _tallyService;
        private readonly TallyXmlParser _xmlParser;
        private readonly VoucherSyncChunkScheduler _scheduler;
        private readonly SyncStateMonitor _syncMonitor;
        private readonly ISyncControlService _syncControl;

        private static readonly XmlReaderSettings ReaderSettings = new()
        {
            Async = true,
            CheckCharacters = false,
            IgnoreWhitespace = true,
            CloseInput = false,
            DtdProcessing = DtdProcessing.Ignore
        };

        public TallyVoucherRequestExecutor(
            TallyXmlService tallyService,
            TallyXmlParser xmlParser,
            VoucherSyncChunkScheduler scheduler,
            SyncStateMonitor syncMonitor,
            ISyncControlService syncControl)
        {
            _tallyService = tallyService;
            _xmlParser = xmlParser;
            _scheduler = scheduler;
            _syncMonitor = syncMonitor;
            _syncControl = syncControl;
        }

        private sealed class Pending
        {
            public required Voucher Voucher { get; init; }
            public required long MasterId { get; init; }
            public required string PartyLedgerName { get; init; }
            public List<LedgerEntry> AccountingAllocations { get; } = new();
            public bool LedgersMerged { get; set; }
            public bool InventoryMerged { get; set; }
        }

        /// <param name="query">Which vouchers (date window, AlterID range, or exact ids).</param>
        /// <param name="allowShrink">Throw <see cref="ChunkOverloadedException"/> when the window
        /// holds more vouchers than the density limit and could still be made smaller.</param>
        public async Task<VoucherFetchResult> FetchAsync(
            Guid orgId,
            Guid runId,
            Guid companyId,
            VoucherQuery query,
            VoucherChunkExecutionMetrics metrics,
            bool allowShrink,
            CancellationToken ct)
        {
            var sw = System.Diagnostics.Stopwatch.StartNew();
            var result = new VoucherFetchResult();
            metrics.WindowUsed = _scheduler.CurrentWindow;

            // ── Pass 1: headers ───────────────────────────────────────────────────
            Guard(orgId, runId, ct);
            _syncControl.BumpProgress(orgId, runId, $"Streaming headers {query}");

            var pending = new Dictionary<long, Pending>();
            var withoutMasterId = new List<Pending>();

            await using (var headerLease = await _tallyService.OpenVoucherCollectionAsync(VoucherPass.Headers, query, ct))
            {
                metrics.PayloadBytes += headerLease.DeclaredSize;
                await ReadVouchersAsync(headerLease.Stream, element =>
                {
                    var voucher = _xmlParser.ParseVoucherHeader(element, orgId, companyId);
                    if (voucher == null)
                    {
                        metrics.RejectedCount++;
                        return;
                    }

                    result.ListedIds.Add(voucher.TallyMasterId);
                    if (voucher.TallyAlterId > result.MaxAlterId) result.MaxAlterId = voucher.TallyAlterId;

                    var item = new Pending
                    {
                        Voucher = voucher,
                        MasterId = TallyValue.Long(TallyXmlParser.GetMasterId(element)),
                        PartyLedgerName = TallyXmlParser.GetPartyLedgerName(element)
                    };
                    result.MasterIdsByTallyId[voucher.TallyMasterId] = item.MasterId;
                    if (item.MasterId > 0) pending[item.MasterId] = item;
                    else withoutMasterId.Add(item);
                }, ct);
            }

            var headerCount = pending.Count + withoutMasterId.Count;
            _syncMonitor.FetchedCount += headerCount;

            if (headerCount == 0)
            {
                metrics.Elapsed = sw.Elapsed;
                _scheduler.Adjust(0, overloaded: false);
                return result;
            }

            // ── Density guard: a smaller window is cheaper for Tally than a huge list ──
            if (allowShrink && headerCount > _scheduler.CoarseDensityLimit && _scheduler.CanShrink)
            {
                metrics.Elapsed = sw.Elapsed;
                _scheduler.Adjust(headerCount, overloaded: true);
                throw new ChunkOverloadedException(headerCount, _scheduler.CoarseDensityLimit, _scheduler.CurrentWindow);
            }

            _syncMonitor.AddLog($"Pass 1: {headerCount} vouchers for {query} in {sw.Elapsed.TotalSeconds:0.#}s.", "INFO", "VOUCHERS");

            // ── Pass 2: lines, in batches of exact MASTERIDs ──────────────────────
            var ids = pending.Keys.OrderBy(id => id).ToList();
            var batches = ids.Chunk(_scheduler.MaxVouchersPerChunk).ToList();
            for (int i = 0; i < batches.Count; i++)
            {
                var batch = batches[i];
                var batchQuery = new VoucherQuery
                {
                    From = query.From,
                    To = query.To,
                    FilterByDate = query.FilterByDate,
                    MasterIds = batch,
                };

                Guard(orgId, runId, ct);
                _syncControl.BumpProgress(orgId, runId, $"Streaming lines {i + 1}/{batches.Count}");
                await MergePassAsync(VoucherPass.Ledgers, batchQuery, pending, metrics, ct);
                await MergePassAsync(VoucherPass.Inventory, batchQuery, pending, metrics, ct);

                if (i + 1 < batches.Count)
                {
                    var pause = _syncMonitor.SyncMode == "Safe" ? Math.Max(500, _syncMonitor.InterBatchDelayMs) : 250;
                    await Task.Delay(pause, ct);
                }
            }

            // Vouchers Tally gave without a MASTERID (should not happen) cannot be batched by
            // id; fetch their lines for the whole window instead.
            if (withoutMasterId.Count > 0)
            {
                _syncMonitor.AddLog($"{withoutMasterId.Count} vouchers have no MASTERID; reading their lines for the whole window.", "WARNING", "VOUCHERS");
                var byStableId = withoutMasterId.ToDictionary(p => p.Voucher.TallyMasterId, StringComparer.OrdinalIgnoreCase);
                await MergeWholeWindowAsync(VoucherPass.Ledgers, query, byStableId, ct);
                await MergeWholeWindowAsync(VoucherPass.Inventory, query, byStableId, ct);
            }

            // ── Finish each voucher: pick the balancing ledger lines, set totals ──
            foreach (var item in pending.Values.Concat(withoutMasterId))
            {
                var v = item.Voucher;
                if (!item.LedgersMerged && !item.InventoryMerged && !v.IsCancelled)
                {
                    result.Rejected.Add(new RejectedVoucher(v.TallyMasterId, item.MasterId, v.VoucherDate,
                        "Tally listed this voucher but did not return its lines"));
                    continue;
                }

                var problem = _xmlParser.FinalizeVoucher(v, item.AccountingAllocations, item.PartyLedgerName);
                if (problem != null)
                {
                    result.Rejected.Add(new RejectedVoucher(v.TallyMasterId, item.MasterId, v.VoucherDate, problem));
                    continue;
                }

                result.Vouchers.Add(v);
            }

            metrics.FetchedCount = result.Vouchers.Count;
            metrics.RejectedCount += result.Rejected.Count;
            metrics.MaxAlterId = (int)Math.Min(int.MaxValue, result.MaxAlterId);
            metrics.Elapsed = sw.Elapsed;
            _scheduler.Adjust(headerCount, overloaded: false);
            return result;
        }

        /// <summary>
        /// Every voucher Tally has for the query, as Tally id → (MASTERID, ALTERID). Light:
        /// three small fields per voucher. Used to find vouchers deleted in Tally and vouchers
        /// that never reached the database.
        /// </summary>
        public async Task<Dictionary<string, (long MasterId, long AlterId)>> ListVoucherIdsAsync(VoucherQuery query, CancellationToken ct)
        {
            var ids = new Dictionary<string, (long, long)>(StringComparer.OrdinalIgnoreCase);
            await using var lease = await _tallyService.OpenVoucherCollectionAsync(VoucherPass.IdList, query, ct);
            await ReadVouchersAsync(lease.Stream, element =>
            {
                var masterId = TallyXmlParser.GetMasterId(element);
                var stableId = TallyXmlParser.GetStableId(element, masterId);
                if (stableId.Length == 0) return;
                ids[stableId] = (TallyValue.Long(masterId), TallyValue.Long(TallyValue.Get(element, "ALTERID")));
            }, ct);
            return ids;
        }

        private async Task MergePassAsync(VoucherPass pass, VoucherQuery query, Dictionary<long, Pending> pending,
            VoucherChunkExecutionMetrics metrics, CancellationToken ct)
        {
            await using var lease = await _tallyService.OpenVoucherCollectionAsync(pass, query, ct);
            metrics.PayloadBytes += lease.DeclaredSize;

            await ReadVouchersAsync(lease.Stream, element =>
            {
                var masterId = TallyValue.Long(TallyXmlParser.GetMasterId(element));
                if (!pending.TryGetValue(masterId, out var item)) return;
                Merge(pass, element, item);
            }, ct);
        }

        private async Task MergeWholeWindowAsync(VoucherPass pass, VoucherQuery query, Dictionary<string, Pending> byStableId, CancellationToken ct)
        {
            await using var lease = await _tallyService.OpenVoucherCollectionAsync(pass, query, ct);
            await ReadVouchersAsync(lease.Stream, element =>
            {
                var stableId = TallyXmlParser.GetStableId(element, TallyXmlParser.GetMasterId(element));
                if (byStableId.TryGetValue(stableId, out var item)) Merge(pass, element, item);
            }, ct);
        }

        private void Merge(VoucherPass pass, XElement element, Pending item)
        {
            if (pass == VoucherPass.Ledgers)
            {
                if (item.LedgersMerged) return; // Tally listed it twice: keep the first copy
                _xmlParser.MergeLedgerEntries(element, item.Voucher);
                item.LedgersMerged = true;
            }
            else
            {
                if (item.InventoryMerged) return;
                _xmlParser.MergeInventoryEntries(element, item.Voucher, item.AccountingAllocations);
                item.InventoryMerged = true;
            }
        }

        /// <summary>
        /// Streams a Tally response and hands each VOUCHER element to <paramref name="onVoucher"/>.
        /// Throws <see cref="TallyRequestException"/> when Tally answered with an error
        /// (LINEERROR, or a bare RESPONSE such as "Unknown Request").
        /// </summary>
        private static async Task ReadVouchersAsync(System.IO.Stream stream, Action<XElement> onVoucher, CancellationToken ct)
        {
            // Real Tally writes raw control characters that XML forbids; the filter drops them as the
            // reply streams in. The engine sends UTF-8 and Tally answers in UTF-8 (a BOM still wins).
            // The lease owns the stream, so it is left open.
            using var filtered = new TallyXmlCharFilter(new System.IO.StreamReader(
                stream, System.Text.Encoding.UTF8, detectEncodingFromByteOrderMarks: true, bufferSize: 64 * 1024, leaveOpen: true));
            using var reader = XmlReader.Create(filtered, ReaderSettings);
            var sawRoot = false;
            try
            {
                await reader.ReadAsync();
                while (!reader.EOF)
                {
                    ct.ThrowIfCancellationRequested();
                    if (reader.NodeType != XmlNodeType.Element)
                    {
                        await reader.ReadAsync();
                        continue;
                    }

                    if (!sawRoot)
                    {
                        sawRoot = true;
                        if (reader.Name.Equals("RESPONSE", StringComparison.OrdinalIgnoreCase))
                        {
                            var text = (await reader.ReadElementContentAsStringAsync()).Trim();
                            throw new TallyRequestException(string.IsNullOrEmpty(text) ? "Tally returned an empty error response." : $"Tally: {text}");
                        }
                    }

                    if (reader.Name.Equals("LINEERROR", StringComparison.OrdinalIgnoreCase))
                    {
                        var text = (await reader.ReadElementContentAsStringAsync()).Trim();
                        throw new TallyRequestException($"Tally refused the request: {text}");
                    }

                    if (reader.Name.Equals("VOUCHER", StringComparison.OrdinalIgnoreCase))
                    {
                        // ReadFrom leaves the reader ON the next node already; reading again here
                        // would skip it (every second voucher when they follow each other).
                        onVoucher((XElement)XNode.ReadFrom(reader));
                        continue;
                    }

                    await reader.ReadAsync();
                }
            }
            catch (XmlException ex)
            {
                throw new TallyRequestException($"Tally sent malformed or cut-off XML: {ex.Message}", transient: true);
            }
        }

        private void Guard(Guid orgId, Guid runId, CancellationToken ct)
        {
            _syncControl.EnsureOwnership(orgId, runId);
            ct.ThrowIfCancellationRequested();
        }
    }
}
