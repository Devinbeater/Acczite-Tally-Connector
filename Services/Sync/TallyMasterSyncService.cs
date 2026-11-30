using System;
using System.Collections.Generic;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Acczite20.Models;
using Acczite20.Services.Tally;
using Microsoft.Extensions.Logging;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Syncs Tally masters in dependency order (groups before ledgers, stock groups before
    /// items). A master list whose ids and AlterIDs are unchanged since the last sync is skipped.
    /// A failed fetch stops the sync; it is never recorded as "no records".
    /// </summary>
    public class TallyMasterSyncService
    {
        // Bump when the fields taken from Tally change, so every master is rewritten once.
        private const string HashVersion = "v3";

        private readonly TallyXmlService _xml;
        private readonly IMasterRepository _repo;
        private readonly ISyncMetadataService _meta;
        private readonly ILogger<TallyMasterSyncService> _log;
        private readonly SyncStateMonitor _syncMonitor;
        private readonly ISyncControlService _syncControl;

        public TallyMasterSyncService(
            TallyXmlService xml,
            IMasterRepository repo,
            ISyncMetadataService meta,
            ILogger<TallyMasterSyncService> log,
            SyncStateMonitor syncMonitor,
            ISyncControlService syncControl)
        {
            _xml = xml;
            _repo = repo;
            _meta = meta;
            _log = log;
            _syncMonitor = syncMonitor;
            _syncControl = syncControl;
        }

        public async Task SyncAllMastersAsync(Guid orgId, bool force = false, CancellationToken ct = default)
        {
            _syncMonitor.AddLog("Master sync started.", "INFO", "MASTERS");

            await SyncPhase("Groups", orgId, () => SyncGroupsAsync(orgId, force, ct), ct);
            await SyncPhase("Ledgers", orgId, () => SyncLedgersAsync(orgId, force, ct), ct);
            await SyncPhase("VoucherTypes", orgId, () => SyncVoucherTypesAsync(orgId, force, ct), ct);
            await SyncPhase("Units", orgId, () => SyncSimpleAsync(orgId, "Units", force, _xml.GetUnitsAsync,
                x => new Unit { Name = x.Name, TallyMasterId = x.TallyMasterId!, TallyAlterId = x.TallyAlterId }, _repo.UpsertUnitsAsync, ct), ct);
            await SyncPhase("Godowns", orgId, () => SyncSimpleAsync(orgId, "Godowns", force, _xml.GetGodownsAsync,
                x => new Godown { Name = x.Name, Parent = x.Parent ?? string.Empty, TallyMasterId = x.TallyMasterId!, TallyAlterId = x.TallyAlterId }, _repo.UpsertGodownsAsync, ct), ct);
            await SyncPhase("StockGroups", orgId, () => SyncSimpleAsync(orgId, "StockGroups", force, _xml.GetStockGroupsAsync,
                x => new StockGroup { Name = x.Name, Parent = x.Parent ?? string.Empty, TallyMasterId = x.TallyMasterId!, TallyAlterId = x.TallyAlterId }, _repo.UpsertStockGroupsAsync, ct), ct);
            await SyncPhase("StockItems", orgId, () => SyncSimpleAsync(orgId, "StockItems", force, _xml.GetStockItemsAsync,
                x => new StockItem
                {
                    Name = x.Name,
                    StockGroup = x.Parent ?? string.Empty,
                    BaseUnit = Prop(x, "BASEUNITS"),
                    OpeningBalance = TallyValue.Quantity(Prop(x, "OPENINGBALANCE")),
                    TallyMasterId = x.TallyMasterId ?? string.Empty,
                    TallyAlterId = x.TallyAlterId
                }, _repo.UpsertStockItemsAsync, ct), ct);
            await SyncPhase("CostCategories", orgId, () => SyncSimpleAsync(orgId, "CostCategories", force, _xml.GetCostCategoriesAsync,
                x => new CostCategory { Name = x.Name, TallyMasterId = x.TallyMasterId!, TallyAlterId = x.TallyAlterId }, _repo.UpsertCostCategoriesAsync, ct), ct);
            await SyncPhase("CostCentres", orgId, () => SyncSimpleAsync(orgId, "CostCentres", force, _xml.GetCostCentresAsync,
                x => new CostCentre { Name = x.Name, CategoryName = x.Parent, TallyMasterId = x.TallyMasterId!, TallyAlterId = x.TallyAlterId }, _repo.UpsertCostCentresAsync, ct), ct);

            _syncMonitor.AddLog("Master sync finished.", "SUCCESS", "MASTERS");
        }

        private async Task SyncPhase(string name, Guid orgId, Func<Task<int>> action, CancellationToken ct)
        {
            var control = _syncControl.GetState(orgId);
            if (control.IsPaused)
                _syncMonitor.SetStage($"Paused {name}", "Sync is paused. Click Resume to continue.", _syncMonitor.ProgressPercent, false);
            await control.PauseGate.WaitAsync(ct);
            control.PauseGate.Release();

            ct.ThrowIfCancellationRequested();
            control.CurrentPhase = $"Master Sync: {name}";
            if (control.CurrentRunId is Guid runId) _syncControl.BumpProgress(orgId, runId, $"Master Sync: {name}");
            _syncMonitor.SetStage($"Master Sync: {name}", $"Processing {name}...", 25, true);

            try
            {
                var sw = System.Diagnostics.Stopwatch.StartNew();
                int count = await WithRetryAsync(name, action, ct);
                if (count > 0)
                {
                    _syncMonitor.TotalRecordsSynced += count;
                    _syncMonitor.UpdateMetrics(_syncMonitor.TotalRecordsSynced, sw.Elapsed.TotalSeconds);
                }
                _syncMonitor.AddLog(count > 0 ? $"{name}: {count} saved." : $"{name}: unchanged.", "SUCCESS", "MASTERS");
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _log.LogError(ex, "Master phase failed: {Phase}", name);
                _syncMonitor.AddLog($"{name} failed: {ex.Message}", "ERROR", "MASTERS");
                throw new InvalidOperationException($"Master sync failed at {name}: {ex.Message}", ex);
            }
        }

        /// <summary>
        /// Retries a master list when Tally did not answer (a busy Tally, or a network blip on a
        /// remote/VCC connection). A refusal from Tally is not retried.
        /// </summary>
        private async Task<int> WithRetryAsync(string name, Func<Task<int>> action, CancellationToken ct)
        {
            var delays = TallyXmlService.IsLocalTally
                ? new[] { TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(20) }
                : new[] { TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(60), TimeSpan.FromSeconds(120) };

            for (int attempt = 0; ; attempt++)
            {
                try
                {
                    return await action();
                }
                catch (TallyRequestException ex) when (ex.Transient && attempt < delays.Length)
                {
                    _syncMonitor.AddLog($"{name}: {ex.Message} Retrying in {delays[attempt].TotalSeconds:0}s.", "WARNING", "MASTERS");
                    await Task.Delay(delays[attempt], ct);
                    if (TallyXmlService.IsCircuitOpen()) _xml.ResetThrottle();
                }
            }
        }

        // ── Groups ─────────────────────────────────────────────────────────────────

        private static readonly Dictionary<string, (string Nature, bool AffectsGrossProfit)> PrimaryGroups =
            new(StringComparer.OrdinalIgnoreCase)
            {
                ["Capital Account"] = ("Liabilities", false),
                ["Loans (Liability)"] = ("Liabilities", false),
                ["Current Liabilities"] = ("Liabilities", false),
                ["Branch / Divisions"] = ("Liabilities", false),
                ["Suspense A/c"] = ("Liabilities", false),
                ["Fixed Assets"] = ("Assets", false),
                ["Investments"] = ("Assets", false),
                ["Current Assets"] = ("Assets", false),
                ["Misc. Expenses (ASSET)"] = ("Assets", false),
                ["Sales Accounts"] = ("Income", true),
                ["Direct Incomes"] = ("Income", true),
                ["Indirect Incomes"] = ("Income", false),
                ["Purchase Accounts"] = ("Expenditure", true),
                ["Direct Expenses"] = ("Expenditure", true),
                ["Indirect Expenses"] = ("Expenditure", false),
            };

        private async Task<int> SyncGroupsAsync(Guid orgId, bool force, CancellationToken ct)
        {
            var data = await _xml.GetGroupsAsync();
            var hash = CalculateHash(data);
            if (!force && await _meta.IsSameHashAsync(orgId, "Groups", hash)) return 0;

            var byName = data.GroupBy(x => x.Name, StringComparer.OrdinalIgnoreCase)
                .ToDictionary(g => g.Key, g => g.First(), StringComparer.OrdinalIgnoreCase);

            // Nature: Tally's own flags when sent (IsRevenue + IsDeemedPositive), otherwise
            // inherited from the parent, otherwise from the primary group's reserved name.
            var natureCache = new Dictionary<string, (string Nature, bool Agp)>(StringComparer.OrdinalIgnoreCase);
            (string Nature, bool Agp) Resolve(TallyMasterDto g, int depth)
            {
                if (natureCache.TryGetValue(g.Name, out var known)) return known;

                (string, bool) value;
                var isRevenue = Prop(g, "ISREVENUE");
                var deemedPositive = Prop(g, "ISDEEMEDPOSITIVE");
                var agpText = Prop(g, "AFFECTSGROSSPROFIT");

                if (isRevenue.Length > 0 && deemedPositive.Length > 0)
                {
                    var revenue = TallyValue.IsYes(isRevenue);
                    var debit = TallyValue.IsYes(deemedPositive);
                    var nature = revenue ? (debit ? "Expenditure" : "Income") : (debit ? "Assets" : "Liabilities");
                    value = (nature, TallyValue.IsYes(agpText));
                }
                else if (string.IsNullOrEmpty(g.Parent) || depth > 20 || !byName.TryGetValue(g.Parent, out var parent))
                {
                    value = PrimaryGroups.TryGetValue(g.Name, out var p) ? p : (string.Empty, TallyValue.IsYes(agpText));
                }
                else
                {
                    var inherited = Resolve(parent, depth + 1);
                    value = (inherited.Nature, agpText.Length > 0 ? TallyValue.IsYes(agpText) : inherited.Agp);
                }

                natureCache[g.Name] = value;
                return value;
            }

            var entities = data.Select(x =>
            {
                var (nature, agp) = Resolve(x, 0);
                return new AccountingGroup
                {
                    Name = x.Name,
                    Parent = x.Parent ?? string.Empty,
                    TallyMasterId = x.TallyMasterId ?? x.Name,
                    TallyAlterId = x.TallyAlterId,
                    NatureOfGroup = nature,
                    AffectsGrossProfit = agp,
                    IsPrimary = string.IsNullOrEmpty(x.Parent),
                    IsAddable = TallyValue.IsYes(Prop(x, "ISADDABLE"))
                };
            }).ToList();

            await _repo.UpsertGroupsAsync(orgId, entities, ct);
            await _meta.SaveHashAsync(orgId, "Groups", hash);
            return entities.Count;
        }

        // ── Ledgers ────────────────────────────────────────────────────────────────

        private async Task<int> SyncLedgersAsync(Guid orgId, bool force, CancellationToken ct)
        {
            var data = await _xml.GetLedgersAsync();
            var hash = CalculateHash(data);
            if (!force && await _meta.IsSameHashAsync(orgId, "Ledgers", hash)) return 0;

            var validGroups = await _repo.GetAccountingGroupNamesAsync(orgId);
            var orphans = data.Count(x => !string.IsNullOrEmpty(x.Parent) && !validGroups.Contains(x.Parent));
            if (orphans > 0)
                _syncMonitor.AddLog($"{orphans} ledger(s) are under a group that was not synced; they are saved anyway.", "WARNING", "MASTERS");

            var entities = data.Select(x => new Ledger
            {
                Name = x.Name,
                ParentGroup = x.Parent ?? string.Empty,
                TallyMasterId = x.TallyMasterId ?? x.Name,
                TallyAlterId = x.TallyAlterId,
                // Tally: negative opening = debit. Stored debit-positive, as the reports expect.
                OpeningBalance = -TallyValue.Amount(Prop(x, "OPENINGBALANCE")),
                MailingName = Prop(x, "MAILINGNAME"),
                Email = Prop(x, "EMAIL"),
                PAN = Prop(x, "INCOMETAXNUMBER"),
                GSTIN = Prop(x, "PARTYGSTIN"),
                GSTRegistrationType = Prop(x, "GSTREGISTRATIONTYPE"),
                State = Prop(x, "LEDSTATENAME"),
                IsBillWise = TallyValue.IsYes(Prop(x, "ISBILLWISEON"))
            }).ToList();

            await _repo.UpsertLedgersAsync(orgId, entities, ct);
            await _meta.SaveHashAsync(orgId, "Ledgers", hash);
            return entities.Count;
        }

        // ── Voucher types ──────────────────────────────────────────────────────────

        private async Task<int> SyncVoucherTypesAsync(Guid orgId, bool force, CancellationToken ct)
        {
            var data = await _xml.GetVoucherTypesAsync();
            var hash = CalculateHash(data);
            if (!force && await _meta.IsSameHashAsync(orgId, "VoucherTypes", hash)) return 0;

            var entities = data.Select(x => new VoucherType
            {
                Name = x.Name,
                Category = string.IsNullOrEmpty(x.Parent) ? x.Name : x.Parent,
                TallyMasterId = x.TallyMasterId,
                TallyAlterId = x.TallyAlterId
            }).ToList();

            await _repo.UpsertVoucherTypesAsync(orgId, entities, ct);
            await _meta.SaveHashAsync(orgId, "VoucherTypes", hash);
            return entities.Count;
        }

        // ── Everything else ────────────────────────────────────────────────────────

        private async Task<int> SyncSimpleAsync<T>(Guid orgId, string key, bool force,
            Func<Task<List<TallyMasterDto>>> fetch, Func<TallyMasterDto, T> map,
            Func<Guid, IEnumerable<T>, CancellationToken, Task> upsert, CancellationToken ct)
        {
            var data = await fetch();
            var hash = CalculateHash(data);
            if (!force && await _meta.IsSameHashAsync(orgId, key, hash)) return 0;

            var entities = data.Select(map).ToList();
            await upsert(orgId, entities, ct);
            await _meta.SaveHashAsync(orgId, key, hash);
            return entities.Count;
        }

        private static string Prop(TallyMasterDto dto, string key) =>
            dto.Properties.TryGetValue(key, out var v) ? TallyValue.Clean(v) : string.Empty;

        private static string CalculateHash(IEnumerable<TallyMasterDto> data)
        {
            var identity = HashVersion + "|" + string.Join("|", data
                .OrderBy(x => x.TallyMasterId, StringComparer.Ordinal)
                .Select(x => $"{x.TallyMasterId}:{x.TallyAlterId}:{x.Name}"));
            return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(identity)));
        }
    }
}
