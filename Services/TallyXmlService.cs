using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using Acczite20.Services.Sync;
using Acczite20.Services.Tally;

namespace Acczite20.Services
{
    public class TallyCompanyInfo
    {
        public string? Name { get; set; }
        public string? Guid { get; set; }
        public DateTimeOffset? BooksFrom { get; set; }
        /// <summary>Highest voucher AlterID in the company ($AltVchId); 0 when Tally does not report it.</summary>
        public long AltVchId { get; set; }
        /// <summary>Highest master AlterID in the company ($AltMstId); 0 when Tally does not report it.</summary>
        public long AltMstId { get; set; }
        public bool IsValid => !string.IsNullOrWhiteSpace(Name) && Name != "None" && Name != "Default Company";
    }

    /// <summary>The three voucher exports the sync uses, plus a light ID list.</summary>
    public enum VoucherPass
    {
        /// <summary>One row per voucher: ids, date, number, type, flags. No lines.</summary>
        Headers,
        /// <summary>Ledger lines with their bills, nested stock lines and tax details.</summary>
        Ledgers,
        /// <summary>Stock lines with their ledger (accounting) allocations.</summary>
        Inventory,
        /// <summary>Only MASTERID / ALTERID / DATE — used to find deleted vouchers.</summary>
        IdList
    }

    /// <summary>Which vouchers to export. Every condition given is applied (AND).</summary>
    public sealed class VoucherQuery
    {
        public DateTimeOffset From { get; init; }
        public DateTimeOffset To { get; init; }
        /// <summary>When false, From/To only set Tally's period; vouchers are not filtered by date.</summary>
        public bool FilterByDate { get; init; } = true;
        /// <summary>Exact Tally MASTERIDs to return (keep each request to a few dozen).</summary>
        public IReadOnlyCollection<long>? MasterIds { get; init; }
        /// <summary>Only vouchers created or altered after this AlterID.</summary>
        public long? AlterIdAbove { get; init; }
        /// <summary>Only vouchers whose AlterID is at most this (pages through changes).</summary>
        public long? AlterIdAtMost { get; init; }

        public override string ToString()
        {
            var parts = new List<string> { $"{From:yyyy-MM-dd}→{To:yyyy-MM-dd}" + (FilterByDate ? "" : " (period only)") };
            if (MasterIds != null) parts.Add($"{MasterIds.Count} ids");
            if (AlterIdAbove != null) parts.Add($"alterid>{AlterIdAbove}");
            if (AlterIdAtMost != null) parts.Add($"alterid<={AlterIdAtMost}");
            return string.Join(", ", parts);
        }
    }

    /// <summary>
    /// Tally connection states for enterprise UI clarity.
    /// </summary>
    public enum TallyConnectionStatus
    {
        NotRunning,           // 🔴 Both XML + ODBC failed
        RunningNoCompany,     // 🟡 Responds but no company open
        RunningWithCompany,   // 🟢 Responds and company loaded
        Error                 // 🟠 Request failed with error
    }

    /// <summary>
    /// Enterprise Tally connector with dual-mode detection (XML + ODBC failover),
    /// timeout protection, and optimized field loading.
    /// </summary>
    public class TallyXmlService
    {
        private readonly HttpClient _httpClient;

        // Separate HttpClient for large master/voucher exports — Tally can take several minutes
        // to serialize thousands of ledgers or vouchers to XML. The default 30s check timeout
        // would fire mid-export, causing the app to retry while Tally is still busy, leading
        // to memory exhaustion and a Tally crash.
        private readonly HttpClient _exportHttpClient;

        // ── Request Gate ───────────────────────────────────────────────────────────
        // Tally's XML server is single-threaded. One request at a time.
        private static readonly System.Threading.SemaphoreSlim _tallyGate = new(1, 1);
        private static DateTime _lastRequestCompletedAt = DateTime.MinValue;

        // Whether the Tally at _editionUrl runs in Educational mode (see TallyDates). Checked at
        // most every 10 minutes, before requests that carry a date range.
        private static string? _editionUrl;
        private static bool _editionEducational;
        private static DateTime _editionCheckedAt = DateTime.MinValue;

        // Exponential backoff: delay = BaseDelayMs × 2^failures, capped at MaxDelayMs.
        // This slows the system geometrically as errors accumulate, before the circuit opens.
        //   0 failures → 1500ms
        //   1 failure  → 3000ms
        //   2 failures → 6000ms (capped)
        //   3 failures → circuit opens
        // ── Backoff timing ─────────────────────────────────────────────────────────
        private const int BaseDelayMs       = 1000;   // hard floor between any two requests (was 4000)
        private const int MaxDelayMs        = 25_000; 
        private const int StreamExtraCostMs = 1500;   

        // ── Adaptive penalty ───────────────────────────────────────────────────────
        // _extraDelayMs accumulates +1500ms each time a response takes > 8s
        // and decays -500ms each time a response takes < 3s (floor: 0).
        // This gives Tally more breathing room proactively — before the circuit opens.
        private static int _extraDelayMs = 0;
        private const int SlowPenaltyThresholdMs  = 8_000; // > 8s → add 1500ms penalty
        private const int SlowPenaltyAddMs        = 1_500;
        private const int FastRecoveryThresholdMs = 3_000; // < 3s → decay 500ms penalty
        private const int FastRecoveryDecayMs     = 500;

        // ── State-Machine Circuit Breaker ──────────────────────────────────────────
        //
        //   Closed ──(3 weighted failures)──► Open ──(180s)──► HalfOpen
        //                                                           │
        //                                                     1 probe request
        //                                                     ┌────┴────┐
        //                                                  success    failure
        //                                                     │          │
        //                                                  Warming    Open (reset timer)
        //                                                     │
        //                                           3 consecutive successes
        //                                                     │
        //                                                   Closed
        //
        // Failure weights (not all failures are equal):
        //   Empty response             → +1  (Tally struggling but alive)
        //   Timeout (TaskCanceled)     → +2  (Tally busy, might be unresponsive)
        //   Connection refused         → +CircuitBreakerThreshold (open immediately)
        //   Slow response (>5s)        → +1  (pre-throttle before hard failure)
        //
        // All state is static — process-wide, shared by every TallyXmlService instance.
        private enum CircuitState { Closed, Open, HalfOpen, Warming }
        private static CircuitState _circuitState       = CircuitState.Closed;
        private static int  _consecutiveFailures        = 0;
        private static DateTime _circuitOpenedAt        = DateTime.MinValue;
        private static bool _probeInFlight              = false;

        // The Tally address the state above belongs to. Failures at one address say nothing about
        // another: right after sign-in the engine checks the default 127.0.0.1:9000, and a refusal
        // there used to pause every request for 180 s, including those to the address the user then
        // saved. So when the configured address changes the state starts afresh, and the answer to a
        // request sent to an earlier address is not counted (see IsCurrentEndpoint).
        private static string? _circuitEndpoint;

        // ── Consecutive-slow cooldown ──────────────────────────────────────────────
        // If the last N responses all took > SlowPenaltyThresholdMs (8s), Tally is in
        // a slow-death spiral. Force a 15s hard pause before the next request.
        // Reset to 0 on any fast response (< FastRecoveryThresholdMs).
        private static int _consecutiveSlowCount = 0;
        private const int CooldownTriggerCount   = 3;
        private const int CooldownDelayMs        = 15_000;
        private static int  _warmingSuccesses           = 0;

        private const int CircuitBreakerThreshold  = 3;    // weighted failure score to open
        private const int CircuitCooldownSeconds   = 180;  // Open → HalfOpen after 3 minutes
        private const int WarmingRequiredSuccesses = 3;    // successes to graduate from Warming → Closed
        private const int SlowResponseThresholdMs  = 3000; // was 5000 — increment failures earlier

        private readonly SyncStateMonitor? _syncMonitor;

        public TallyXmlService(SyncStateMonitor? syncMonitor = null)
        {
            // Timeouts are applied per request (see RequestTimeout), because a Tally on another
            // machine — a cloud server or a port forwarded from Tally's own cloud — answers far
            // slower than one on this PC.
            _httpClient = new HttpClient { Timeout = System.Threading.Timeout.InfiniteTimeSpan };
            _exportHttpClient = new HttpClient { Timeout = System.Threading.Timeout.InfiniteTimeSpan };

            _syncMonitor = syncMonitor;
        }

        private string TallyUrl => BuildTallyEndpoint(SessionManager.Instance.TallyHost, SessionManager.Instance.TallyXmlPort).Url;

        /// <summary>
        /// Where Tally's XML server is. The host may be a name or IP ("127.0.0.1",
        /// "10.0.0.5", "tally.example.com") or a full URL for Tally behind a proxy or tunnel
        /// ("https://tally.example.com", "http://user:pass@host:9000"). Credentials in the URL
        /// are sent as HTTP Basic authentication, never as part of the address.
        /// </summary>
        public static (string Url, string? BasicAuth, bool IsLocal) BuildTallyEndpoint(string? host, int port)
        {
            var h = (host ?? string.Empty).Trim();
            if (h.Length == 0) h = "127.0.0.1";

            if (h.Contains("://", StringComparison.Ordinal) && Uri.TryCreate(h, UriKind.Absolute, out var uri))
            {
                string? auth = null;
                if (!string.IsNullOrEmpty(uri.UserInfo))
                {
                    auth = Convert.ToBase64String(Encoding.UTF8.GetBytes(Uri.UnescapeDataString(uri.UserInfo)));
                }
                var builder = new UriBuilder(uri) { UserName = string.Empty, Password = string.Empty };
                // No port in the URL: an http:// address means Tally's own port; https:// stays on 443.
                if (uri.IsDefaultPort && uri.Scheme == Uri.UriSchemeHttp && !h.Contains($":{uri.Port}", StringComparison.Ordinal))
                    builder.Port = port;
                return (builder.Uri.ToString(), auth, IsLoopbackHost(uri.Host));
            }

            var isIpv6 = h.Count(c => c == ':') > 1 && !h.StartsWith("[", StringComparison.Ordinal);
            var hostPart = isIpv6 ? $"[{h}]" : h;
            return ($"http://{hostPart}:{port}/", null, IsLoopbackHost(h));
        }

        private static bool IsLoopbackHost(string host)
        {
            var h = host.Trim('[', ']');
            return h.Equals("localhost", StringComparison.OrdinalIgnoreCase)
                || h == "127.0.0.1" || h == "::1"
                || (System.Net.IPAddress.TryParse(h, out var ip) && System.Net.IPAddress.IsLoopback(ip));
        }

        /// <summary>True when Tally runs on this PC; remote Tally gets longer timeouts.</summary>
        public static bool IsLocalTally => BuildTallyEndpoint(SessionManager.Instance.TallyHost, SessionManager.Instance.TallyXmlPort).IsLocal;

        private static TimeSpan RequestTimeout(bool export) => (export, IsLocalTally) switch
        {
            (false, true) => TimeSpan.FromSeconds(30),
            (false, false) => TimeSpan.FromSeconds(90),
            (true, true) => TimeSpan.FromMinutes(3),
            (true, false) => TimeSpan.FromMinutes(10),
        };

        private HttpRequestMessage NewTallyRequest(string envelope)
        {
            var endpoint = BuildTallyEndpoint(SessionManager.Instance.TallyHost, SessionManager.Instance.TallyXmlPort);
            var request = new HttpRequestMessage(HttpMethod.Post, endpoint.Url)
            {
                Content = new StringContent(envelope, Encoding.UTF8, "application/xml")
            };
            if (endpoint.BasicAuth != null)
                request.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Basic", endpoint.BasicAuth);
            return request;
        }

        private static void TryWriteDebugFile(string name, string content)
        {
            try
            {
                var folder = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "Acczite");
                System.IO.Directory.CreateDirectory(folder);
                System.IO.File.WriteAllText(System.IO.Path.Combine(folder, name), content);
            }
            catch
            {
                // Debug copies only; never let them break a request.
            }
        }

        // ════════════════════════════════════════════════════
        //  1. DUAL-MODE DETECTION (XML → ODBC fallover)
        // ════════════════════════════════════════════════════
        public async Task<TallyConnectionStatus> DetectTallyStatusAsync()
        {
            _syncMonitor?.AddLog("Checking Tally XML connectivity...", "DEBUG", "TALLY");
            if (await IsTallyRunningAsync())
            {
                _syncMonitor?.AddLog("Tally XML responded. Verifying company status...", "DEBUG", "TALLY");
                if (await HasLoadedCompanyAsync())
                {
                    _syncMonitor?.AddLog("Tally is running with an open company.", "SUCCESS", "TALLY");
                    return TallyConnectionStatus.RunningWithCompany;
                }
                _syncMonitor?.AddLog("Tally is running but NO company is found.", "WARNING", "TALLY");
                return TallyConnectionStatus.RunningNoCompany;
            }

            _syncMonitor?.AddLog("Tally XML disconnected. Attempting ODBC fallback...", "DEBUG", "TALLY");
            
            try
            {
                string odbcConnStr = $"Driver={{Tally ODBC Driver64}};Server={SessionManager.Instance.TallyHost};Port={SessionManager.Instance.TallyOdbcPort};Connect Timeout=3;";
                using var cts = new System.Threading.CancellationTokenSource(TimeSpan.FromSeconds(3));
                using var conn = new System.Data.Odbc.OdbcConnection(odbcConnStr);
                await conn.OpenAsync(cts.Token);
                _syncMonitor?.AddLog("Tally ODBC (64-bit) responded.", "SUCCESS", "TALLY");
                return TallyConnectionStatus.RunningNoCompany;
            }
            catch { }
            try
            {
                string odbcConnStr32 = $"Driver={{Tally ODBC Driver}};Server={SessionManager.Instance.TallyHost};Port={SessionManager.Instance.TallyOdbcPort};Connect Timeout=3;";
                using var cts = new System.Threading.CancellationTokenSource(TimeSpan.FromSeconds(3));
                using var conn = new System.Data.Odbc.OdbcConnection(odbcConnStr32);
                await conn.OpenAsync(cts.Token);
                _syncMonitor?.AddLog("Tally ODBC (32-bit) responded.", "SUCCESS", "TALLY");
                return TallyConnectionStatus.RunningNoCompany; 
            }
            catch { }

            _syncMonitor?.AddLog("Tally not responding on XML or ODBC ports.", "ERROR", "TALLY");
            return TallyConnectionStatus.NotRunning;
        }

        public async Task<bool> IsTallyRunningAsync()
        {
            try
            {
                var xml = await SendEnvelopeAsync(@"<ENVELOPE><HEADER><VERSION>1</VERSION><TALLYREQUEST>Export</TALLYREQUEST><TYPE>Data</TYPE><ID>List of Companies</ID></HEADER><BODY><DESC></DESC></BODY></ENVELOPE>");
                return !string.IsNullOrWhiteSpace(xml);
            }
            catch { return false; }
        }

        /// <summary>
        /// Every company currently open (loaded) in Tally, with its books-from date and the
        /// highest voucher/master AlterIDs. Empty when Tally is unreachable or has none open.
        /// </summary>
        public async Task<List<TallyCompanyInfo>> GetOpenCompaniesAsync()
        {
            var envelope = @"
<ENVELOPE>
  <HEADER>
    <VERSION>1</VERSION>
    <TALLYREQUEST>Export</TALLYREQUEST>
    <TYPE>Collection</TYPE>
    <ID>AccziteOpenCompanies</ID>
  </HEADER>
  <BODY>
    <DESC>
      <STATICVARIABLES>
        <SVEXPORTFORMAT>$$SysName:XML</SVEXPORTFORMAT>
      </STATICVARIABLES>
      <TDL>
        <TDLMESSAGE>
          <COLLECTION NAME=""AccziteOpenCompanies"" ISMODIFY=""No"">
            <TYPE>Company</TYPE>
            <FETCH>NAME, GUID, BOOKSFROM, STARTINGFROM, ALTVCHID, ALTMSTID</FETCH>
          </COLLECTION>
        </TDLMESSAGE>
      </TDL>
    </DESC>
  </BODY>
</ENVELOPE>";
            var result = new List<TallyCompanyInfo>();
            var response = await SendEnvelopeAsync(envelope);
            var doc = TallyValue.LoadXml(response, out var parseError);
            if (doc == null && !string.IsNullOrEmpty(response))
                _syncMonitor?.AddLog($"Could not read Tally's company list: {parseError}", "ERROR", "TALLY");
            if (doc == null || TallyValue.LineError(doc) != null) return result;

            foreach (var comp in doc.Descendants().Where(e => e.Name.LocalName.Equals("COMPANY", StringComparison.OrdinalIgnoreCase)))
            {
                var info = new TallyCompanyInfo
                {
                    Name = TallyValue.Get(comp, "NAME"),
                    Guid = TallyValue.Get(comp, "GUID"),
                    BooksFrom = TallyValue.Date(TallyValue.Get(comp, "BOOKSFROM")) ?? TallyValue.Date(TallyValue.Get(comp, "STARTINGFROM")),
                    AltVchId = TallyValue.Long(TallyValue.Get(comp, "ALTVCHID")),
                    AltMstId = TallyValue.Long(TallyValue.Get(comp, "ALTMSTID")),
                };
                if (info.IsValid && !result.Any(c => string.Equals(c.Name, info.Name, StringComparison.OrdinalIgnoreCase)))
                    result.Add(info);
            }
            return result;
        }

        /// <summary>
        /// The company to sync: the one selected in the app when it is open in Tally, otherwise
        /// the only open company. Name is empty when several are open and none was selected.
        /// </summary>
        public async Task<TallyCompanyInfo> GetActiveCompanyDetailedAsync()
        {
            var open = await GetOpenCompaniesAsync();
            var selected = SessionManager.Instance.TallyCompanyName?.Trim();
            var match = open.FirstOrDefault(c => string.Equals(c.Name, selected, StringComparison.OrdinalIgnoreCase));
            if (match != null) return match;
            if (open.Count == 1) return open[0];
            return new TallyCompanyInfo();
        }

        public async Task<string> GetCurrentCompanyNameAsync()
        {
            try
            {
                var open = await GetOpenCompaniesAsync();
                if (open.Count == 0) return "None";

                var selected = SessionManager.Instance.TallyCompanyName?.Trim();
                var match = open.FirstOrDefault(c => string.Equals(c.Name, selected, StringComparison.OrdinalIgnoreCase));
                return (match ?? open[0]).Name ?? "None";
            }
            catch { return "None"; }
        }

        /// <summary>
        /// Queries Tally for the company's "Books beginning from" date ($BooksFrom / BOOKSFROM).
        /// Returns null if Tally is not running, no company is open, or the field is unavailable.
        /// The caller should fall back to (today - 2 years) when null is returned.
        /// </summary>
        public async Task<DateTimeOffset?> GetCompanyBooksFromAsync()
        {
            var company = await GetActiveCompanyDetailedAsync();
            return company.BooksFrom;
        }

        private async Task<DateTimeOffset?> GetCompanyBooksFromLegacyAsync()
        {
            var envelope = @"
<ENVELOPE>
  <HEADER>
    <VERSION>1</VERSION>
    <TALLYREQUEST>Export</TALLYREQUEST>
    <TYPE>Collection</TYPE>
    <ID>AccziteCompanyDates</ID>
  </HEADER>
  <BODY>
    <DESC>
      <STATICVARIABLES>
        <SVEXPORTFORMAT>$$SysName:XML</SVEXPORTFORMAT>
      </STATICVARIABLES>
      <TDL>
        <TDLMESSAGE>
          <COLLECTION NAME=""AccziteCompanyDates"" ISMODIFY=""No"">
            <TYPE>Company</TYPE>
            <FETCH>NAME, BOOKSFROM, STARTINGFROM</FETCH>
          </COLLECTION>
        </TDLMESSAGE>
      </TDL>
    </DESC>
  </BODY>
</ENVELOPE>";
            try
            {
                var response = await SendEnvelopeAsync(envelope);
                if (string.IsNullOrWhiteSpace(response) || HasLineError(response))
                    return null;

                // Try BOOKSFROM first, fall back to STARTINGFROM
                foreach (var tag in new[] { "BOOKSFROM", "STARTINGFROM" })
                {
                    var value = ExtractFirstTagValue(response, tag);
                    if (!string.IsNullOrWhiteSpace(value))
                    {
                        // Tally returns dates as yyyyMMdd (e.g. "20250401")
                        if (DateTime.TryParseExact(value.Trim(), "yyyyMMdd",
                                System.Globalization.CultureInfo.InvariantCulture,
                                System.Globalization.DateTimeStyles.None, out var dt))
                            return new DateTimeOffset(dt, TimeSpan.Zero);

                        // Fallback: d-MMM-yyyy (e.g. "1-Apr-2025")
                        if (DateTime.TryParse(value.Trim(),
                                System.Globalization.CultureInfo.InvariantCulture,
                                System.Globalization.DateTimeStyles.None, out dt))
                            return new DateTimeOffset(dt, TimeSpan.Zero);
                    }
                }
                return null;
            }
            catch { return null; }
        }

        public static bool IsUnresolvedCompany(string? companyName)
        {
            return string.IsNullOrWhiteSpace(companyName)
                || string.Equals(companyName, "None", StringComparison.OrdinalIgnoreCase)
                || string.Equals(companyName, "Default Company", StringComparison.OrdinalIgnoreCase);
        }

        private static string? ExtractFirstTagValue(string xml, string tagName)
        {
            var open  = $"<{tagName}>";
            var close = $"</{tagName}>";
            var start = xml.IndexOf(open, StringComparison.OrdinalIgnoreCase);
            if (start < 0) return null;
            start += open.Length;
            var end = xml.IndexOf(close, start, StringComparison.OrdinalIgnoreCase);
            return end < 0 ? null : xml[start..end].Trim();
        }

        public async Task<decimal> GetTallyTrialBalanceTotalAsync()
        {
            // We fetch the 'Summary' which is the base of Trial Balance but much lighter to parse.
            // Specifically, we want the Total Opening Balance of all ledgers to verify masters.
            string envelope = $@"
<ENVELOPE>
  <HEADER><TALLYREQUEST>Export Data</TALLYREQUEST></HEADER>
  <BODY>
    <EXPORTDATA>
      <REQUESTDESC>
        {GetStaticVariablesXml()}
        <REPORTNAME>Trial Balance</REPORTNAME>
      </REQUESTDESC>
    </EXPORTDATA>
  </BODY>
</ENVELOPE>";

            try
            {
                var response = await SendEnvelopeAsync(envelope);
                if (string.IsNullOrEmpty(response)) return 0;

                // Tally XML reports are often deep. We look for the DEBIT/CREDIT grand totals.
                var settings = new System.Xml.XmlReaderSettings { CheckCharacters = false };
                using var reader = System.Xml.XmlReader.Create(new System.IO.StringReader(response), settings);
                var doc = XDocument.Load(reader);

                // Trial Balance Totals are usually at the end of the report in <DSPTOTALS> or similar.
                // We'll search for the numeric value associated with opening/closing sums.
                var totalNode = doc.Descendants().LastOrDefault(x => x.Name.LocalName.Equals("DSPTOTAL", StringComparison.OrdinalIgnoreCase));
                if (totalNode != null && decimal.TryParse(totalNode.Value.Replace(",", ""), out var val)) return Math.Abs(val);

                // Fallback: look for any 'OpeningBalance' style tag in summary
                var summaryNode = doc.Descendants().FirstOrDefault(x => x.Name.LocalName.Contains("OPENING") && x.Name.LocalName.Contains("TOTAL"));
                if (summaryNode != null && decimal.TryParse(summaryNode.Value.Replace(",", ""), out var sVal)) return Math.Abs(sVal);
            }
            catch { }
            return 0;
        }

        public async Task<List<string>> GetTallyCompaniesAsync()
        {
            var envelope = @"
<ENVELOPE>
  <HEADER><TALLYREQUEST>Export Data</TALLYREQUEST></HEADER>
  <BODY>
    <EXPORTDATA>
      <REQUESTDESC>
        <STATICVARIABLES><SVEXPORTFORMAT>$$SysName:XML</SVEXPORTFORMAT></STATICVARIABLES>
        <REPORTNAME>List of Companies</REPORTNAME>
      </REQUESTDESC>
    </EXPORTDATA>
  </BODY>
</ENVELOPE>";
            
            var response = await SendEnvelopeAsync(envelope);
            var companies = new List<string>();

            if (!string.IsNullOrWhiteSpace(response))
            {
                try
                {
                    // Use CheckCharacters = false to ignore 0x04 and other illegal XML chars
                    var settings = new System.Xml.XmlReaderSettings { CheckCharacters = false };
                    using var reader = System.Xml.XmlReader.Create(new System.IO.StringReader(response), settings);
                    var doc = XDocument.Load(reader);
                    
                    var compNodes = doc.Descendants().Where(x => x.Name.LocalName.Equals("COMPANY", StringComparison.OrdinalIgnoreCase)).ToList();
                    
                    if (compNodes.Count > 0)
                    {
                        foreach (var node in compNodes)
                        {
                            var name = node.Elements().FirstOrDefault(x => x.Name.LocalName.Equals("NAME", StringComparison.OrdinalIgnoreCase))?.Value 
                                    ?? node.Attributes().FirstOrDefault(x => x.Name.LocalName.Equals("NAME", StringComparison.OrdinalIgnoreCase))?.Value;
                            if (!string.IsNullOrEmpty(name)) companies.Add(name);
                        }
                    }
                    
                    if (companies.Count == 0)
                    {
                        companies = doc.Descendants().Where(x => x.Name.LocalName.Equals("NAME", StringComparison.OrdinalIgnoreCase))
                                       .Select(x => x.Value).Distinct().ToList();
                    }
                }
                catch { }
            }

            var current = await GetCurrentCompanyNameAsync();
            if (!IsUnresolvedCompany(current))
            {
                companies.RemoveAll(x => string.Equals(x?.Trim(), current, StringComparison.OrdinalIgnoreCase));
                companies.Insert(0, current);
            }

            return companies
                .Where(x => !IsUnresolvedCompany(x))
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();
        }

        public async Task<List<string>> GetTallyCollectionsAsync()
        {
            var knownCollections = new[]
            {
                "List of Ledgers", "List of Groups", "List of Voucher Types", "List of Stock Items",
                "List of Stock Groups", "List of Cost Centres", "List of Cost Categories", "List of Currencies",
                "List of Budgets", "List of Units", "List of Godowns", "List of Payroll Categories",
                "List of Payroll Cost Centres", "List of Attendance Types", "List of Employees", "Voucher", "Day Book",
                "Banking", "Balance Sheet", "Profit & Loss", "Stock Summary"
            };

            return knownCollections.ToList();
        }

        public async Task<List<string>> GetCollectionFieldsAsync(string reportName)
        {
            var today = DateTime.Now.ToString("yyyyMMdd");
            var envelope = $@"
<ENVELOPE>
  <HEADER><TALLYREQUEST>Export Data</TALLYREQUEST></HEADER>
  <BODY>
    <EXPORTDATA>
      <REQUESTDESC>
        {GetStaticVariablesXml(today, today)}
        <REPORTNAME>{reportName}</REPORTNAME>
      </REQUESTDESC>
    </EXPORTDATA>
  </BODY>
</ENVELOPE>";
            try
            {
                var response = await SendEnvelopeAsync(envelope);
                if (string.IsNullOrWhiteSpace(response)) return new List<string>();

                var settings = new System.Xml.XmlReaderSettings { CheckCharacters = false };
                using var reader = System.Xml.XmlReader.Create(new System.IO.StringReader(response), settings);
                var doc = XDocument.Load(reader);
                var excludeNodes = new HashSet<string> { "ENVELOPE", "HEADER", "BODY", "EXPORTDATA", "REQUESTDESC", "REPORTNAME", "TALLYREQUEST", "STATICVARIABLES", "SVEXPORTFORMAT", "SVFROMDATE", "SVTODATE", "DESC", "LINENO", "SVCURRENTCOMPANY", "SVCURRENTCOMPANY" };
                return doc.Descendants().Where(e => !e.HasElements && e.Parent != null).Select(e => e.Name.LocalName).Where(n => !excludeNodes.Contains(n, StringComparer.OrdinalIgnoreCase)).Distinct().OrderBy(n => n).ToList();
            }
            catch { return new List<string>(); }
        }

        public async Task<int> GetCollectionCountAsync(string collectionOrReport, DateTimeOffset? fromDate = null, DateTimeOffset? toDate = null)
        {
            try
            {
                var from = (fromDate ?? DateTimeOffset.Now.AddDays(-1)).ToString("yyyyMMdd");
                var to   = (toDate   ?? DateTimeOffset.Now).ToString("yyyyMMdd");

                // Optimization: Use a minimal TDL that ONLY returns the count
                string envelope = $@"
<ENVELOPE>
  <HEADER><TALLYREQUEST>Export Data</TALLYREQUEST></HEADER>
  <BODY>
    <EXPORTDATA>
      <REQUESTDESC>
        {GetStaticVariablesXml(from, to)}
        <REPORTNAME>{collectionOrReport}</REPORTNAME>
      </REQUESTDESC>
    </EXPORTDATA>
  </BODY>
</ENVELOPE>";

                var response = await SendEnvelopeAsync(envelope);
                if (string.IsNullOrWhiteSpace(response)) return 0;

                // Tally reports often return a list or a summary. 
                // We count occurrence of common voucher/master tags.
                // For "Voucher" or "Day Book", we can use a more precise collection probe later.
                var count = response.Split(new[] { "<VOUCHER", "<LEDGER", "<STOCKITEM", "<GROUP" }, StringSplitOptions.None).Length - 1;
                return Math.Max(0, count);
            }
            catch { return 0; }
        }

        /// <summary>
        /// True when the Tally at the configured address runs in Educational mode, which accepts
        /// only the 1st, 2nd and 31st of a month as dates. Asked of Tally itself
        /// ($$LicenseInfo:IsEducationalMode) and remembered for 10 minutes. When Tally does not
        /// answer, the last known answer for that address is used (false if there is none).
        /// </summary>
        public async Task<bool> IsEducationalModeAsync()
        {
            var url = TallyUrl;
            if (_editionUrl == url && DateTime.UtcNow - _editionCheckedAt < TimeSpan.FromMinutes(10))
                return _editionEducational;

            const string envelope = @"
<ENVELOPE>
  <HEADER>
    <VERSION>1</VERSION>
    <TALLYREQUEST>Export</TALLYREQUEST>
    <TYPE>Collection</TYPE>
    <ID>AccziteEdition</ID>
  </HEADER>
  <BODY>
    <DESC>
      <STATICVARIABLES>
        <SVEXPORTFORMAT>$$SysName:XML</SVEXPORTFORMAT>
      </STATICVARIABLES>
      <TDL>
        <TDLMESSAGE>
          <COLLECTION NAME=""AccziteEdition"" ISMODIFY=""No"">
            <TYPE>Company</TYPE>
            <NATIVEMETHOD>Name</NATIVEMETHOD>
            <COMPUTE>AccziteIsEducational : $$LicenseInfo:IsEducationalMode</COMPUTE>
          </COLLECTION>
        </TDLMESSAGE>
      </TDL>
    </DESC>
  </BODY>
</ENVELOPE>";

            var doc = TallyValue.LoadXml(await SendEnvelopeAsync(envelope), out _);
            var value = doc?.Descendants()
                .FirstOrDefault(e => e.Name.LocalName.Equals("ACCZITEISEDUCATIONAL", StringComparison.OrdinalIgnoreCase))
                ?.Value?.Trim();
            var known = _editionUrl == url && _editionEducational;
            if (string.IsNullOrEmpty(value)) return known; // no answer: keep what we knew, check again next time

            var educational = value.Equals("Yes", StringComparison.OrdinalIgnoreCase);
            if (educational && !known)
                _syncMonitor?.AddLog(
                    "Tally is running in Educational mode, which accepts only the 1st, 2nd and 31st of a month as dates. " +
                    "Date ranges sent to it are widened to those days: a few extra vouchers may be read, none are missed.",
                    "WARNING", "TALLY");

            _editionUrl = url;
            _editionEducational = educational;
            _editionCheckedAt = DateTime.UtcNow;
            return educational;
        }

        /// <summary>Collection names shown on the sync screen that can be counted, and their Tally object type.</summary>
        private static readonly Dictionary<string, string> CountableTypes = new(StringComparer.OrdinalIgnoreCase)
        {
            ["List of Ledgers"] = "Ledger",
            ["List of Groups"] = "Group",
            ["List of Voucher Types"] = "VoucherType",
            ["List of Stock Items"] = "StockItem",
            ["List of Stock Groups"] = "StockGroup",
            ["List of Cost Centres"] = "CostCentre",
            ["List of Cost Categories"] = "CostCategory",
            ["List of Units"] = "Unit",
            ["List of Godowns"] = "Godown",
            ["Voucher"] = "Voucher",
            ["Day Book"] = "Voucher",
            ["Daybook"] = "Voucher",
        };

        /// <summary>
        /// Number of objects in each named collection for the current company, in one request.
        /// Names that cannot be counted, and any failure, are left out of the result (logged as a
        /// warning) so the screen shows no number instead of a false 0.
        /// </summary>
        public async Task<Dictionary<string, int>> GetMultiCollectionCountsAsync(IEnumerable<string> collections)
        {
            var results = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);

            // Only names that map to a Tally object type the sync itself reads. Reports such as
            // "Balance Sheet" have no count, and an unknown TYPE would make Tally refuse the whole
            // request. A name left out of the result shows no count on screen (not a false 0).
            var wanted = collections
                .Where(c => CountableTypes.ContainsKey(c))
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();
            if (wanted.Count == 0) return results;
            var types = wanted.Select(c => CountableTypes[c]).Distinct(StringComparer.OrdinalIgnoreCase).ToList();

            // $$NumItems is a computed value, so it needs COMPUTE (NATIVEMETHOD only fetches stored
            // fields). Each type gets its own small collection; the company comes from
            // SVCURRENTCOMPANY, the same as every sync request.
            var computes = new StringBuilder();
            var counted = new StringBuilder();
            foreach (var type in types)
            {
                computes.AppendLine($"            <COMPUTE>AccziteCount{type} : $$NumItems:AccziteCountOf{type}</COMPUTE>");
                counted.AppendLine($"          <COLLECTION NAME=\"AccziteCountOf{type}\" ISMODIFY=\"No\"><TYPE>{type}</TYPE></COLLECTION>");
            }

            var envelope = $@"
<ENVELOPE>
  <HEADER>
    <VERSION>1</VERSION>
    <TALLYREQUEST>Export</TALLYREQUEST>
    <TYPE>Collection</TYPE>
    <ID>AccziteCounts</ID>
  </HEADER>
  <BODY>
    <DESC>
      {GetStaticVariablesXml()}
      <TDL>
        <TDLMESSAGE>
          <COLLECTION NAME=""AccziteCounts"" ISMODIFY=""No"">
            <TYPE>Company</TYPE>
            <NATIVEMETHOD>Name</NATIVEMETHOD>
{computes}          </COLLECTION>
{counted}        </TDLMESSAGE>
      </TDL>
    </DESC>
  </BODY>
</ENVELOPE>";

            var response = await SendEnvelopeAsync(envelope);
            if (string.IsNullOrWhiteSpace(response))
            {
                _syncMonitor?.AddLog("Could not count Tally collections: Tally did not answer.", "WARNING", "TALLY");
                return results;
            }

            var doc = TallyValue.LoadXml(response, out var parseError);
            var refusal = TallyValue.LineError(doc);
            if (doc == null || refusal != null)
            {
                _syncMonitor?.AddLog($"Could not count Tally collections: {refusal ?? parseError}", "WARNING", "TALLY");
                return results;
            }

            // One COMPANY row per loaded company; the counts are for the current company, so prefer its row.
            var rows = doc.Descendants().Where(e => e.Name.LocalName.Equals("COMPANY", StringComparison.OrdinalIgnoreCase)
                                                    && e.Elements().Any(x => x.Name.LocalName.StartsWith("ACCZITECOUNT", StringComparison.OrdinalIgnoreCase))).ToList();
            var current = SessionManager.Instance.TallyCompanyName?.Trim();
            var row = rows.FirstOrDefault(r => string.Equals(TallyValue.Get(r, "NAME"), current, StringComparison.OrdinalIgnoreCase)) ?? rows.FirstOrDefault();
            if (row == null)
            {
                _syncMonitor?.AddLog("Could not count Tally collections: no company is open in Tally.", "WARNING", "TALLY");
                return results;
            }

            foreach (var name in wanted)
            {
                var value = TallyValue.Get(row, "AccziteCount" + CountableTypes[name]);
                if (int.TryParse(value, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var count))
                    results[name] = count;
            }
            return results;
        }

        public async Task<string?> ExportCollectionXmlAsync(string collectionOrReport, DateTimeOffset? fromDate = null, DateTimeOffset? toDate = null, bool isCollection = true, string? idList = null, string? customTdl = null, Dictionary<string, string>? variables = null)
        {
            try
            {
                using var lease = await OpenCollectionXmlStreamAsync(collectionOrReport, fromDate, toDate, isCollection, default, idList, customTdl, variables);
                if (lease == null) return null;

                using var reader = new System.IO.StreamReader(lease.Stream);
                var clean = TallyXmlText.Clean(await reader.ReadToEndAsync(), out var removed);
                if (removed > 0)
                    _syncMonitor?.AddLog($"Removed {removed:N0} control characters that XML does not allow from Tally's reply for {collectionOrReport}.", "DEBUG", "TALLY");
                return clean;
            }
            catch (Exception ex)
            {
                _syncMonitor?.AddLog($"ExportCollectionXmlAsync failed: {ex.Message}", "ERROR", "TALLY");
                return null;
            }
        }

        public async Task<(System.IO.Stream? Stream, long Size)> ExportCollectionXmlStreamAsync(string collectionOrReport, DateTimeOffset? fromDate = null, DateTimeOffset? toDate = null, bool isCollection = true)
        {
            try
            {
                var lease = await OpenCollectionXmlStreamAsync(collectionOrReport, fromDate, toDate, isCollection);
                if (lease == null) return (null, 0);
                return (lease.Stream, lease.DeclaredSize);
            }
            catch (Exception ex)
            {
                _syncMonitor?.AddLog($"ExportCollectionXmlStreamAsync failed: {ex.Message}", "ERROR", "TALLY");
                return (null, 0);
            }
        }

        public async Task<TallyXmlStreamLease?> OpenCollectionXmlStreamAsync(
            string collectionOrReport,
            DateTimeOffset? fromDate = null,
            DateTimeOffset? toDate = null,
            bool isCollection = true,
            CancellationToken ct = default,
            string? idList = null,
            string? customTdl = null,
            Dictionary<string, string>? variables = null)
        {
            var from = (fromDate ?? DateTimeOffset.Now.AddDays(-1)).ToString("yyyyMMdd");
            var to = (toDate ?? DateTimeOffset.Now).ToString("yyyyMMdd");

            string envelope;
            if (isCollection)
            {
                var collectionTdl = GetSingleCollectionTdl(collectionOrReport);

                // A date range only goes with a collection that filters by date, or when the caller
                // asked for one. Master lists (ledgers, groups, …) get neither the range nor the
                // date formula: real TallyPrime EDU 1.1.7.2 stopped answering (one core at 100%,
                // no reply, needed a restart) when the ledger list was sent with a range of
                // yesterday–today, and answered instantly without it.
                var filtersByDate = (customTdl ?? collectionTdl).Contains("AccziteDateFilter", StringComparison.Ordinal);
                var sendDates = filtersByDate || fromDate != null || toDate != null;
                var dateFilterTdl = filtersByDate ? @"
            <SYSTEM TYPE=""Formulae"" NAME=""AccziteDateFilter"">
               ($Date &gt;= ##SVFROMDATE) AND ($Date &lt;= ##SVTODATE)
            </SYSTEM>" : "";

                if (!string.IsNullOrEmpty(idList))
                {
                    collectionTdl = collectionTdl.Replace(
                        "<FILTER>AccziteDateFilter</FILTER>",
                        "<FILTER>AccziteDateFilter</FILTER><FILTER>AccziteIdFilter</FILTER>");
                }

                string idFilterTdl = string.IsNullOrEmpty(idList) ? "" : @"
            <SYSTEM TYPE=""Variable"" NAME=""AccziteIdList"" DATATYPE=""String""/>
            <SYSTEM TYPE=""Formulae"" NAME=""AccziteIdFilter"">
              $$Contains:("",""+##AccziteIdList+"",""):("",""+$$String:$MASTERID+"","")
            </SYSTEM>";

                if (sendDates) await IsEducationalModeAsync(); // decides how GetStaticVariablesXml writes the range
                var varsXml = sendDates ? GetStaticVariablesXml(from, to, idList) : GetStaticVariablesXml(null, null, idList);
                if (variables != null)
                {
                    foreach (var kv in variables)
                    {
                        varsXml += $"\n        <SV{kv.Key.ToUpper()}>{kv.Value}</SV{kv.Key.ToUpper()}>";
                    }
                }

                envelope = $@"
<ENVELOPE>
  <HEADER>
    <VERSION>1</VERSION>
    <TALLYREQUEST>Export</TALLYREQUEST>
    <TYPE>Collection</TYPE>
    <ID>{collectionOrReport}</ID>
  </HEADER>
  <BODY>
    <DESC>
        {varsXml}
        <TDL>
          <TDLMESSAGE>
            {customTdl ?? collectionTdl}
            {idFilterTdl}{dateFilterTdl}
          </TDLMESSAGE>
        </TDL>
    </DESC>
  </BODY>
</ENVELOPE>";
            }
            else
            {
                await IsEducationalModeAsync(); // reports always carry a range
                envelope = $@"
<ENVELOPE>
  <HEADER><TALLYREQUEST>Export Data</TALLYREQUEST></HEADER>
  <BODY>
    <EXPORTDATA>
      <REQUESTDESC>
        {GetStaticVariablesXml(from, to)}
        <REPORTNAME>{collectionOrReport}</REPORTNAME>
      </REQUESTDESC>
    </EXPORTDATA>
  </BODY>
</ENVELOPE>";
            }

            return await SendStreamAsync(envelope, $"{collectionOrReport} | from={from} to={to}", ct);
        }

        /// <summary>
        /// Exports vouchers for one pass of the sync. Throws <see cref="TallyRequestException"/>
        /// when Tally cannot be reached or refuses, and OperationCanceledException when the
        /// caller cancels; never returns a silent empty result for an error.
        /// The returned lease holds Tally's single request slot until it is disposed, so
        /// dispose it before starting the next request.
        /// </summary>
        public async Task<TallyXmlStreamLease> OpenVoucherCollectionAsync(VoucherPass pass, VoucherQuery query, CancellationToken ct)
        {
            var name = pass switch
            {
                VoucherPass.Headers => "AccziteVoucherHeaders",
                VoucherPass.Ledgers => "AccziteVoucherLedgers",
                VoucherPass.Inventory => "AccziteVoucherInventory",
                _ => "AccziteVoucherIds",
            };

            var fetch = pass switch
            {
                VoucherPass.Headers => "MASTERID, ALTERID, GUID, DATE, EFFECTIVEDATE, VOUCHERNUMBER, VOUCHERTYPENAME, REFERENCE, NARRATION, PARTYLEDGERNAME, ISCANCELLED, ISOPTIONAL",
                VoucherPass.Ledgers => "MASTERID, ISCANCELLED, ISOPTIONAL, ALLLEDGERENTRIES.*, ALLLEDGERENTRIES.BILLALLOCATIONS.*, ALLLEDGERENTRIES.INVENTORYALLOCATIONS.*",
                VoucherPass.Inventory => "MASTERID, ISCANCELLED, ISOPTIONAL, ALLINVENTORYENTRIES.*, ALLINVENTORYENTRIES.ACCOUNTINGALLOCATIONS.*",
                _ => "MASTERID, ALTERID, DATE",
            };

            var filters = new StringBuilder();
            var formulae = new StringBuilder();

            if (query.FilterByDate)
            {
                filters.Append("<FILTER>AccziteDateFilter</FILTER>");
                // '<' and '>' are written as entities: the TDL travels inside XML.
                formulae.Append(@"
            <SYSTEM TYPE=""Formulae"" NAME=""AccziteDateFilter"">($Date &gt;= ##SVFROMDATE) AND ($Date &lt;= ##SVTODATE)</SYSTEM>");
            }

            if (query.MasterIds != null && query.MasterIds.Count > 0)
            {
                filters.Append("<FILTER>AccziteIdFilter</FILTER>");
                var ors = string.Join(" OR ", query.MasterIds.Distinct().Select(id => $"($MasterID = {id})"));
                formulae.Append($@"
            <SYSTEM TYPE=""Formulae"" NAME=""AccziteIdFilter"">{ors}</SYSTEM>");
            }

            if (query.AlterIdAbove.HasValue)
            {
                filters.Append("<FILTER>AccziteAlterFilter</FILTER>");
                formulae.Append($@"
            <SYSTEM TYPE=""Formulae"" NAME=""AccziteAlterFilter"">$AlterID &gt; {query.AlterIdAbove.Value}</SYSTEM>");
            }

            if (query.AlterIdAtMost.HasValue)
            {
                filters.Append("<FILTER>AccziteAlterCeiling</FILTER>");
                formulae.Append($@"
            <SYSTEM TYPE=""Formulae"" NAME=""AccziteAlterCeiling"">$AlterID &lt;= {query.AlterIdAtMost.Value}</SYSTEM>");
            }

            var from = query.From.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            var to = query.To.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture);
            await IsEducationalModeAsync(); // decides how GetStaticVariablesXml writes the range

            var envelope = $@"
<ENVELOPE>
  <HEADER>
    <VERSION>1</VERSION>
    <TALLYREQUEST>Export</TALLYREQUEST>
    <TYPE>Collection</TYPE>
    <ID>{name}</ID>
  </HEADER>
  <BODY>
    <DESC>
        {GetStaticVariablesXml(from, to)}
        <TDL>
          <TDLMESSAGE>
            <COLLECTION NAME=""{name}"" ISMODIFY=""No"">
              <TYPE>Voucher</TYPE>
              {filters}
              <FETCH>{fetch}</FETCH>
            </COLLECTION>{formulae}
          </TDLMESSAGE>
        </TDL>
    </DESC>
  </BODY>
</ENVELOPE>";

            var lease = await SendStreamAsync(envelope, $"{name} | {query}", ct);
            if (lease == null)
            {
                ct.ThrowIfCancellationRequested();
                var reason = IsCircuitOpen()
                    ? $"Tally is paused after repeated errors; retrying in {CircuitCooldownRemaining()}s."
                    : $"Tally at {TallyUrl} did not answer the {pass} request.";
                throw new TallyRequestException(reason, transient: true);
            }
            return lease;
        }

        /// <summary>
        /// Sends one export and returns the response stream. Holds Tally's single request slot
        /// until the lease is disposed. Returns null when Tally could not be reached.
        /// </summary>
        private async Task<TallyXmlStreamLease?> SendStreamAsync(string envelope, string label, CancellationToken ct)
        {
            FollowConfiguredEndpoint();
            if (IsCircuitOpen())
            {
                _syncMonitor?.AddLog($"Circuit breaker {_circuitState} ({CircuitCooldownRemaining()}s remaining).", "WARNING", "CIRCUIT");
                return null;
            }

            bool isProbe = (_circuitState == CircuitState.HalfOpen);
            if (isProbe && !TryBeginProbe()) return null;

            try
            {
                _syncMonitor?.AddLog("Waiting for Tally Gate (stream)...", "DEBUG", "TALLY");
                await _tallyGate.WaitAsync(ct);
            }
            catch
            {
                if (isProbe) _probeInFlight = false;
                throw;
            }

            HttpResponseMessage? response = null;
            CancellationTokenSource? timeout = null;
            bool releaseGate = true;
            var waited = new System.Diagnostics.Stopwatch();
            string? endpoint = null; // where the request went, set just before it is sent
            try
            {
                var adaptiveDelay = CurrentDelayMs(isStream: true);
                var msSinceLastRequest = (DateTime.UtcNow - _lastRequestCompletedAt).TotalMilliseconds;
                if (msSinceLastRequest < adaptiveDelay)
                {
                    await Task.Delay((int)(adaptiveDelay - msSinceLastRequest), ct);
                }

                TryWriteDebugFile("tally_request_stream.xml", envelope);
                _syncMonitor?.AddLog($"[TALLY→] {label} | company={SessionManager.Instance.TallyCompanyName}", "DEBUG", "TALLY");

                endpoint = ConfiguredEndpoint();
                using var request = NewTallyRequest(envelope);
                timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
                timeout.CancelAfter(RequestTimeout(export: true));

                waited.Start();
                response = await _exportHttpClient.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token);

                if (!response.IsSuccessStatusCode)
                {
                    RecordFailureWeighted(1, endpoint);
                    _syncMonitor?.AddLog($"Tally answered HTTP {(int)response.StatusCode} for {label}.", "ERROR", "TALLY");
                    return null;
                }

                var stream = await response.Content.ReadAsStreamAsync(timeout.Token);
                RecordSuccess(endpoint);

                releaseGate = false;
                var heldResponse = response;
                var heldTimeout = timeout;
                return new TallyXmlStreamLease(
                    stream,
                    response.Content.Headers.ContentLength,
                    async () =>
                    {
                        try { await stream.DisposeAsync(); }
                        finally
                        {
                            heldResponse.Dispose();
                            heldTimeout.Dispose();
                            _lastRequestCompletedAt = DateTime.UtcNow;
                            _tallyGate.Release();
                        }
                    });
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // The caller cancelled: not Tally's fault, so it does not count against Tally.
                if (isProbe) _probeInFlight = false;
                throw;
            }
            catch (Exception ex)
            {
                RecordException(ex, label, waited.Elapsed, RequestTimeout(export: true), endpoint);
                return null;
            }
            finally
            {
                if (releaseGate)
                {
                    response?.Dispose();
                    timeout?.Dispose();
                    _lastRequestCompletedAt = DateTime.UtcNow;
                    _tallyGate.Release();
                }
            }
        }

        /// <summary>
        /// Returns the TDL COLLECTION definition for only the requested collection name.
        /// Keeping definitions isolated prevents Tally from compiling unused collections
        /// on every request, which was the primary cause of Tally XML server crashes.
        /// </summary>
        private static string GetSingleCollectionTdl(string collectionName) => collectionName switch
        {
            "AccziteVoucherHeaders" => @"
            <COLLECTION NAME=""AccziteVoucherHeaders"" ISMODIFY=""No"">
              <TYPE>Voucher</TYPE>
              <FILTER>AccziteDateFilter</FILTER>
              <FETCH>MASTERID</FETCH>
            </COLLECTION>",

            "AccziteVoucherLedgers" => @"
            <COLLECTION NAME=""AccziteVoucherLedgers"" ISMODIFY=""No"">
              <TYPE>Voucher</TYPE>
              <FILTER>AccziteDateFilter</FILTER>
              <FETCH>MASTERID, ISCANCELLED, ISOPTIONAL, REFERENCE, NARRATION, ALLLEDGERENTRIES.*</FETCH>
            </COLLECTION>",

            // Used as Pass 3 in the min-window 3-pass fallback.
            // Fetches root-level inventory entries — much lighter than ALLLEDGERENTRIES.
            "AccziteVoucherInventory" => @"
            <COLLECTION NAME=""AccziteVoucherInventory"" ISMODIFY=""No"">
              <TYPE>Voucher</TYPE>
              <FILTER>AccziteDateFilter</FILTER>
              <FETCH>MASTERID, ISCANCELLED, ISOPTIONAL, ALLINVENTORYENTRIES.*</FETCH>
            </COLLECTION>",

            "AccziteVoucherGST" => @"
            <COLLECTION NAME=""AccziteVoucherGST"" ISMODIFY=""No"">
              <TYPE>Voucher</TYPE>
              <FILTER>AccziteDateFilter</FILTER>
              <FETCH>MASTERID, TAXCLASSIFICATIONDETAILS.*</FETCH>
            </COLLECTION>",

            "AccziteVoucherDiscoveryCollection" => @"
            <COLLECTION NAME=""AccziteVoucherDiscoveryCollection"" ISMODIFY=""No"">
              <TYPE>Voucher</TYPE>
              <FILTER>AccziteDateFilter</FILTER>
              <FETCH>MASTERID, ALTERID, DATE, VOUCHERNUMBER</FETCH>
            </COLLECTION>",

            "AccziteVoucherPipeline" => @"
            <COLLECTION NAME=""AccziteVoucherPipeline"" ISMODIFY=""No"">
              <TYPE>Voucher</TYPE>
              <FILTER>AccziteDateFilter</FILTER>
              <FETCH>MASTERID, ALTERID, GUID, DATE, VOUCHERNUMBER, REFERENCE, VOUCHERTYPENAME, PARTYLEDGERNAME, EFFECTIVEDATE, NARRATION, ISCANCELLED, ISOPTIONAL, ALLLEDGERENTRIES.*, ALLINVENTORYENTRIES.*, INVENTORYALLOCATIONS.*, TAXCLASSIFICATIONDETAILS.*</FETCH>
            </COLLECTION>",

            // Pass 2 of the two-pass pipeline — ledger + inventory detail only.
            // Excludes scalar header fields so Tally doesn't serialise them twice.
            // ALLLEDGERENTRIES.* includes nested INVENTORYALLOCATIONS and TAXCLASSIFICATIONDETAILS.
            // ALLINVENTORYENTRIES.* covers root-level inventory entries (non-accounting vouchers).
            "AccziteVoucherDetail" => @"
            <COLLECTION NAME=""AccziteVoucherDetail"" ISMODIFY=""No"">
              <TYPE>Voucher</TYPE>
              <FILTER>AccziteDateFilter</FILTER>
              <FETCH>MASTERID, ALTERID, GUID, DATE, VOUCHERNUMBER, REFERENCE, VOUCHERTYPENAME, PARTYLEDGERNAME, EFFECTIVEDATE, NARRATION, ISCANCELLED, ISOPTIONAL, ALLLEDGERENTRIES.*, ALLINVENTORYENTRIES.*</FETCH>
            </COLLECTION>",

            "AccziteLedgerHeaders" => @"
            <COLLECTION NAME=""AccziteLedgerHeaders"" ISMODIFY=""No"">
              <TYPE>Ledger</TYPE>
              <FETCH>MASTERID, NAME, PARENT, OPENINGBALANCE, ALTERID</FETCH>
            </COLLECTION>",

            "AccziteLedgerDetails" => @"
            <COLLECTION NAME=""AccziteLedgerDetails"" ISMODIFY=""No"">
              <TYPE>Ledger</TYPE>
              <FETCH>MASTERID, NAME, PARENT, CLOSINGBALANCE, MAILINGNAME, ADDRESS, STATENAME, PINCODE, INCOMETAXNUMBER, EMAIL, ISBILLWISEON, PARTYGSTIN, GSTREGISTRATIONTYPE, GSTAPPLICABILITY</FETCH>
            </COLLECTION>",

            // ── Balance Sheet: Assets + Liabilities groups with closing balances ──
            // Used by Phase 8 to snapshot group-level balance sheet data from Tally.
            "AccziteBalanceSheetGroups" => @"
            <COLLECTION NAME=""AccziteBalanceSheetGroups"" ISMODIFY=""No"">
              <TYPE>Group</TYPE>
              <FETCH>MASTERID, NAME, PARENT, NATUREOFGROUP, OPENINGBALANCE, CLOSINGBALANCE, ISADDABLE</FETCH>
              <FILTER>AccziteBalanceSheetFilter</FILTER>
            </COLLECTION>
            <SYSTEM TYPE=""Formulae"" NAME=""AccziteBalanceSheetFilter"">
              $NatureOfGroup = ""Assets"" OR $NatureOfGroup = ""Liabilities""
            </SYSTEM>",

            // ── Profit & Loss: Income + Expenditure groups with closing balances ──
            "AccziteProfitLossGroups" => @"
            <COLLECTION NAME=""AccziteProfitLossGroups"" ISMODIFY=""No"">
              <TYPE>Group</TYPE>
              <FETCH>MASTERID, NAME, PARENT, NATUREOFGROUP, OPENINGBALANCE, CLOSINGBALANCE, AFFECTSGROSSPROFIT</FETCH>
              <FILTER>AcczitePLFilter</FILTER>
            </COLLECTION>
            <SYSTEM TYPE=""Formulae"" NAME=""AcczitePLFilter"">
              $NatureOfGroup = ""Income"" OR $NatureOfGroup = ""Expenditure""
            </SYSTEM>",

            // ── Banking: Bank account and bank OD ledgers with closing balances ──
            // Covers both current/savings (Bank Accounts) and overdraft (Bank OD A/c) groups.
            "AccziteBankingLedgers" => @"
            <COLLECTION NAME=""AccziteBankingLedgers"" ISMODIFY=""No"">
              <TYPE>Ledger</TYPE>
              <FETCH>MASTERID, NAME, PARENT, OPENINGBALANCE, CLOSINGBALANCE, ADDRESS, MAILINGNAME, BANKACNO, IFSCODE</FETCH>
              <FILTER>AccziteBankFilter</FILTER>
            </COLLECTION>
            <SYSTEM TYPE=""Formulae"" NAME=""AccziteBankFilter"">
              $Parent = ""Bank Accounts"" OR $Parent = ""Bank OD A/c"" OR $Parent = ""Bank Accounts (Under)""
            </SYSTEM>",

            // ── Stock Summary: All stock items with quantity, rate, value ──
            // CLOSINGRATE and CLOSINGVALUE are Tally-computed as of the active company period.
            "AccziteStockSummary" => @"
            <COLLECTION NAME=""AccziteStockSummary"" ISMODIFY=""No"">
              <TYPE>StockItem</TYPE>
              <FETCH>MASTERID, NAME, PARENT, CATEGORY, BASEUNITS, OPENINGBALANCE, CLOSINGBALANCE, CLOSINGRATE, CLOSINGVALUE</FETCH>
            </COLLECTION>",

            "List of Groups" => @"
            <COLLECTION NAME=""List of Groups"" ISMODIFY=""No"">
              <TYPE>Group</TYPE>
              <FETCH>MASTERID, GUID, NAME, PARENT, ALTERID, ISREVENUE, ISDEEMEDPOSITIVE, AFFECTSGROSSPROFIT, ISADDABLE</FETCH>
            </COLLECTION>",

            "AccziteLedgerMasters" => @"
            <COLLECTION NAME=""AccziteLedgerMasters"" ISMODIFY=""No"">
              <TYPE>Ledger</TYPE>
              <FETCH>MASTERID, GUID, NAME, PARENT, ALTERID, OPENINGBALANCE, MAILINGNAME, EMAIL, INCOMETAXNUMBER, PARTYGSTIN, GSTREGISTRATIONTYPE, LEDSTATENAME, ISBILLWISEON</FETCH>
            </COLLECTION>",

            "List of Voucher Types" => @"
            <COLLECTION NAME=""List of Voucher Types"" ISMODIFY=""No"">
              <TYPE>VoucherType</TYPE>
              <FETCH>MASTERID, GUID, NAME, PARENT, ALTERID</FETCH>
            </COLLECTION>",

            "List of Units" => @"
            <COLLECTION NAME=""List of Units"" ISMODIFY=""No"">
              <TYPE>Unit</TYPE>
              <FETCH>MASTERID, NAME, ALTERID</FETCH>
            </COLLECTION>",

            "List of Godowns" => @"
            <COLLECTION NAME=""List of Godowns"" ISMODIFY=""No"">
              <TYPE>Godown</TYPE>
              <FETCH>MASTERID, GUID, NAME, PARENT, ALTERID</FETCH>
            </COLLECTION>",

            "List of Stock Groups" => @"
            <COLLECTION NAME=""List of Stock Groups"" ISMODIFY=""No"">
              <TYPE>StockGroup</TYPE>
              <FETCH>MASTERID, GUID, NAME, PARENT, ALTERID</FETCH>
            </COLLECTION>",

            "List of Stock Items" => @"
            <COLLECTION NAME=""List of Stock Items"" ISMODIFY=""No"">
              <TYPE>StockItem</TYPE>
              <FETCH>MASTERID, GUID, NAME, PARENT, ALTERID, BASEUNITS, OPENINGBALANCE, OPENINGVALUE</FETCH>
            </COLLECTION>",

            "List of Cost Categories" => @"
            <COLLECTION NAME=""List of Cost Categories"" ISMODIFY=""No"">
              <TYPE>CostCategory</TYPE>
              <FETCH>MASTERID, NAME, ALTERID</FETCH>
            </COLLECTION>",

            "List of Cost Centres" => @"
            <COLLECTION NAME=""List of Cost Centres"" ISMODIFY=""No"">
              <TYPE>CostCentre</TYPE>
              <FETCH>MASTERID, GUID, NAME, PARENT, ALTERID</FETCH>
            </COLLECTION>",

            // Fallback: request the named collection without a FETCH restriction.
            // NOTE: does NOT default to Voucher type — that was the bug causing VoucherType
            // requests to fetch all vouchers and hang for 120s.
            _ => $@"
            <COLLECTION NAME=""{collectionName}"" ISMODIFY=""No"">
              <TYPE>{collectionName}</TYPE>
              <FETCH>MASTERID, GUID, NAME, PARENT, ALTERID</FETCH>
            </COLLECTION>"
        };

        private async Task<bool> HasLoadedCompanyAsync()
        {
            // Use GetCurrentCompanyNameAsync which has its own self-contained
            // Collection-style envelope — no dependency on custom TDL or SVCURRENTCOMPANY.
            var company = await GetCurrentCompanyNameAsync();
            return !IsUnresolvedCompany(company);
        }

        private async Task<string?> ExportCollectionByIdAsync(string collectionId)
        {
            var envelope = $@"
<ENVELOPE>
  <HEADER>
    <VERSION>1</VERSION>
    <TALLYREQUEST>Export</TALLYREQUEST>
    <TYPE>Collection</TYPE>
    <ID>{collectionId}</ID>
  </HEADER>
  <BODY>
    <DESC>
      {GetStaticVariablesXml()}
    </DESC>
  </BODY>
</ENVELOPE>";

            return await SendEnvelopeAsync(envelope);
        }

        // ── Circuit Breaker state machine ─────────────────────────────────────────

        private static string ConfiguredEndpoint() =>
            BuildTallyEndpoint(SessionManager.Instance.TallyHost, SessionManager.Instance.TallyXmlPort).Url;

        /// <summary>True when <paramref name="endpoint"/> (where a request was sent) is still the configured address.</summary>
        private static bool IsCurrentEndpoint(string? endpoint) =>
            endpoint == null || string.Equals(endpoint, ConfiguredEndpoint(), StringComparison.OrdinalIgnoreCase);

        /// <summary>
        /// Moves the breaker state to the configured address. When it differs from the address the
        /// state was built at, everything is reset and the previous address is returned; otherwise null.
        /// Works however the address was changed (the Electron app's settings or the WPF app's).
        /// </summary>
        private static string? FollowConfiguredEndpointCore()
        {
            var current = ConfiguredEndpoint();
            var previous = System.Threading.Interlocked.Exchange(ref _circuitEndpoint, current);
            if (previous == null || string.Equals(previous, current, StringComparison.OrdinalIgnoreCase))
                return null;

            _circuitState = CircuitState.Closed;
            _probeInFlight = false;
            _warmingSuccesses = 0;
            System.Threading.Interlocked.Exchange(ref _consecutiveFailures, 0);
            System.Threading.Interlocked.Exchange(ref _consecutiveSlowCount, 0);
            System.Threading.Interlocked.Exchange(ref _extraDelayMs, 0);
            _editionCheckedAt = DateTime.MinValue;
            return previous;
        }

        /// <summary>Same as <see cref="FollowConfiguredEndpointCore"/>, and says so in the sync log.</summary>
        private void FollowConfiguredEndpoint()
        {
            var previous = FollowConfiguredEndpointCore();
            if (previous != null)
                _syncMonitor?.AddLog(
                    $"Tally address changed from {previous} to {ConfiguredEndpoint()}. Problems at the old address no longer count, so requests go out at once.",
                    "INFO", "CIRCUIT");
        }

        public static bool IsCircuitOpen()
        {
            FollowConfiguredEndpointCore();
            if (_circuitState == CircuitState.Closed || _circuitState == CircuitState.Warming)
                return false;

            if (_circuitState == CircuitState.Open)
            {
                if ((DateTime.UtcNow - _circuitOpenedAt).TotalSeconds >= CircuitCooldownSeconds)
                    _circuitState = CircuitState.HalfOpen;
                else
                    return true;
            }

            // HalfOpen: only one probe at a time
            if (_circuitState == CircuitState.HalfOpen)
                return _probeInFlight;

            return false;
        }

        public static int CircuitCooldownRemaining()
        {
            if (_circuitState != CircuitState.Open) return 0;
            var remaining = CircuitCooldownSeconds - (int)(DateTime.UtcNow - _circuitOpenedAt).TotalSeconds;
            return Math.Max(0, remaining);
        }

        /// <summary>
        /// Exponential backoff: delay = BaseDelayMs × 2^failures + _extraDelayMs, capped at MaxDelayMs.
        /// In Warming state a fixed 4s delay gives Tally a soft ramp-up period.
        /// _extraDelayMs is a per-response penalty that accumulates when Tally is slow.
        /// </summary>
        public static int CurrentDelayMs(bool isStream = false)
        {
            int delay;
            if (_circuitState == CircuitState.Warming)
            {
                delay = 4000; // soft ramp-up: fixed 4s (matches new BaseDelayMs) until circuit closes
            }
            else
            {
                var exp = Math.Min(_consecutiveFailures, 4); // cap exponent: 2^4=16 → 64000ms before cap
                delay = (int)(BaseDelayMs * Math.Pow(2, exp));
                delay = Math.Min(delay, MaxDelayMs);
            }
            delay += _extraDelayMs; // adaptive slow-response penalty (0 when Tally is healthy)
            return isStream ? delay + StreamExtraCostMs : delay;
        }

        private void RecordSuccess(string? endpoint = null)
        {
            if (!IsCurrentEndpoint(endpoint)) return; // an answer from the previous address proves nothing about this one

            if (_circuitState == CircuitState.HalfOpen)
            {
                // Probe OK — enter Warming instead of snapping back to full speed
                _circuitState  = CircuitState.Warming;
                _probeInFlight = false;
                _warmingSuccesses = 0;
                System.Threading.Interlocked.Exchange(ref _consecutiveFailures, 1); // start from 1, not 0, for soft ramp
                _syncMonitor?.AddLog("Circuit breaker WARMING — probe succeeded. Ramping up slowly.", "SUCCESS", "CIRCUIT");
                return;
            }

            if (_circuitState == CircuitState.Warming)
            {
                var ws = System.Threading.Interlocked.Increment(ref _warmingSuccesses);
                if (ws >= WarmingRequiredSuccesses)
                {
                    _circuitState = CircuitState.Closed;
                    _warmingSuccesses = 0;
                    System.Threading.Interlocked.Exchange(ref _consecutiveFailures, 0);
                    _syncMonitor?.AddLog("Circuit breaker CLOSED — warm-up complete.", "SUCCESS", "CIRCUIT");
                }
                return;
            }

            System.Threading.Interlocked.Exchange(ref _consecutiveFailures, 0);
        }

        /// <summary>
        /// Records a failure with a given weight. Different failure types carry different weights
        /// so the breaker reacts proportionally to severity.
        /// </summary>
        private void RecordFailureWeighted(int weight, string? endpoint = null)
        {
            if (!IsCurrentEndpoint(endpoint))
            {
                _syncMonitor?.AddLog(
                    $"A request to the previous Tally address {endpoint} failed after the address was changed; not counted against {ConfiguredEndpoint()}.",
                    "DEBUG", "CIRCUIT");
                return;
            }

            // Any failure during recovery re-opens the circuit immediately.
            if (_circuitState == CircuitState.HalfOpen || _circuitState == CircuitState.Warming)
            {
                _circuitOpenedAt  = DateTime.UtcNow;
                _circuitState     = CircuitState.Open;
                _probeInFlight    = false;
                _warmingSuccesses = 0;
                System.Threading.Interlocked.Exchange(ref _consecutiveFailures, CircuitBreakerThreshold);
                _syncMonitor?.AddLog(
                    $"Circuit breaker re-OPENED during recovery. Next probe in {CircuitCooldownSeconds}s.",
                    "ERROR", "CIRCUIT");
                return;
            }

            var failures = System.Threading.Interlocked.Add(ref _consecutiveFailures, weight);
            if (failures >= CircuitBreakerThreshold && _circuitState == CircuitState.Closed)
            {
                _circuitOpenedAt = DateTime.UtcNow;
                _circuitState    = CircuitState.Open;
                _syncMonitor?.AddLog(
                    $"Circuit breaker OPENED (score={failures}). All requests paused for {CircuitCooldownSeconds}s.",
                    "ERROR", "CIRCUIT");
            }
            if (_syncMonitor != null) _syncMonitor.TallyHealth = GetHealthState();
        }

        /// <summary>
        /// The request's name for the log: the collection ID or report name in the envelope.
        /// </summary>
        private static string RequestLabel(string envelope)
        {
            var m = System.Text.RegularExpressions.Regex.Match(envelope, @"<(ID|REPORTNAME)>\s*([^<]{1,80}?)\s*</\1>", System.Text.RegularExpressions.RegexOptions.IgnoreCase);
            return m.Success ? m.Groups[2].Value : "request";
        }

        /// <summary>
        /// The whole cause of a failed request, for the log. HttpClient's own message ("An error
        /// occurred while sending the request") hides it; the inner exceptions say whether the
        /// connection was refused, reset or cut off, and our own timeout shows as a cancellation.
        /// </summary>
        internal static string ExplainException(Exception ex, TimeSpan? timeout = null)
        {
            if (ex is OperationCanceledException && timeout is { } t)
                return $"no answer within {t.TotalSeconds:N0} s";

            var parts = new List<string>();
            for (var e = ex; e != null && parts.Count < 4; e = e.InnerException)
            {
                var m = e.Message.Trim();
                if (e is HttpRequestException hre && hre.HttpRequestError != HttpRequestError.Unknown) m += $" [{hre.HttpRequestError}]";
                if (e is System.Net.Sockets.SocketException se) m += $" [{se.SocketErrorCode}]";
                if (m.Length > 0 && !parts.Contains(m)) parts.Add(m);
            }
            return string.Join(" → ", parts);
        }

        /// <summary>
        /// Classifies an exception, records the matching failure weight and logs the cause.
        /// <paramref name="endpoint"/> is the address the request went to: when the configured
        /// address has changed since, the failure is logged but not counted.
        /// </summary>
        private void RecordException(Exception ex, string? label = null, TimeSpan? elapsed = null, TimeSpan? timeout = null, string? endpoint = null)
        {
            var where = label == null ? "" : $" on {label}";
            var after = elapsed == null ? "" : $" after {elapsed.Value.TotalSeconds:N1} s";
            if (!IsCurrentEndpoint(endpoint))
            {
                _syncMonitor?.AddLog(
                    $"Tally error{where}{after} at the previous address {endpoint} (not counted; Tally is now {ConfiguredEndpoint()}): {ExplainException(ex, timeout)}",
                    "WARNING", "TALLY");
                return;
            }

            // HttpClient wraps the socket error, so look inside it.
            var se = ex as System.Net.Sockets.SocketException
                     ?? ex.InnerException as System.Net.Sockets.SocketException
                     ?? ex.InnerException?.InnerException as System.Net.Sockets.SocketException;
            if (se != null &&
                (se.SocketErrorCode == System.Net.Sockets.SocketError.ConnectionRefused ||
                 se.SocketErrorCode == System.Net.Sockets.SocketError.HostUnreachable ||
                 se.SocketErrorCode == System.Net.Sockets.SocketError.HostNotFound))
            {
                // Connection refused = Tally is dead. Open immediately.
                _syncMonitor?.AddLog($"Tally connection refused — opening circuit immediately.", "ERROR", "CIRCUIT");
                RecordFailureWeighted(CircuitBreakerThreshold);
            }
            else if (ex is TaskCanceledException || ex is TimeoutException ||
                     (ex is HttpRequestException && ex.InnerException is System.Net.Sockets.SocketException))
            {
                // Timeout = Tally is overloaded. Weight 2.
                _syncMonitor?.AddLog($"Tally timeout — backoff increased (weight 2).", "WARNING", "CIRCUIT");
                RecordFailureWeighted(2);
            }
            else
            {
                RecordFailureWeighted(1);
            }
            _syncMonitor?.AddLog($"Tally error{where}{after}: {ExplainException(ex, timeout)}", "ERROR", "TALLY");
        }

        /// <summary>
        /// Called after a successful response. Manages both the circuit-breaker failure score
        /// and the adaptive _extraDelayMs penalty:
        ///   • response > 8s  → +1500ms penalty + soft failure score increment
        ///   • response > 3s  → soft failure score increment (backoff increase)
        ///   • response &lt; 3s  → decay _extraDelayMs by 500ms
        /// </summary>
        private void RecordResponseTime(TimeSpan elapsed)
        {
            if (elapsed.TotalMilliseconds >= SlowPenaltyThresholdMs && _circuitState == CircuitState.Closed)
            {
                // Very slow (> 8s): escalate per-request penalty AND increment failure score.
                var newExtra = System.Threading.Interlocked.Add(ref _extraDelayMs, SlowPenaltyAddMs);
                System.Threading.Interlocked.Increment(ref _consecutiveFailures);

                // Consecutive-slow cooldown: if N requests in a row all took > 8s, force a
                // hard 15s pause so Tally's GC can recover before the next request fires.
                var slowCount = System.Threading.Interlocked.Increment(ref _consecutiveSlowCount);
                if (slowCount >= CooldownTriggerCount)
                {
                    System.Threading.Interlocked.Exchange(ref _extraDelayMs,
                        Math.Max(_extraDelayMs, CooldownDelayMs));
                    _syncMonitor?.AddLog(
                        $"Tally slow x{slowCount} in a row — forcing {CooldownDelayMs / 1000}s cooldown before next request.",
                        "ERROR", "THROTTLE");
                }
                else
                {
                    _syncMonitor?.AddLog(
                        $"Tally very slow ({elapsed.TotalSeconds:N1}s) — extra delay now {newExtra}ms ({slowCount}/{CooldownTriggerCount} before cooldown).",
                        "WARNING", "THROTTLE");
                }
                return;
            }

            if (elapsed.TotalMilliseconds >= SlowResponseThresholdMs && _circuitState == CircuitState.Closed)
            {
                System.Threading.Interlocked.Increment(ref _consecutiveFailures);
                _syncMonitor?.AddLog(
                    $"Tally slow response ({elapsed.TotalSeconds:N1}s) — backoff increased pre-emptively.",
                    "WARNING", "TALLY");
                return;
            }

            // Fast response — reset slow-streak and decay the extra penalty.
            System.Threading.Interlocked.Exchange(ref _consecutiveSlowCount, 0);
            if (elapsed.TotalMilliseconds < FastRecoveryThresholdMs && _extraDelayMs > 0)
            {
                var newExtra = Math.Max(0, _extraDelayMs - FastRecoveryDecayMs);
                System.Threading.Interlocked.Exchange(ref _extraDelayMs, newExtra);
                if (newExtra == 0)
                    _syncMonitor?.AddLog("Throttle penalties fully recovered — Tally healthy.", "SUCCESS", "THROTTLE");
            }
            if (_syncMonitor != null) _syncMonitor.TallyHealth = GetHealthState();
        }

        /// <summary>
        /// Resets the adaptive throttle penalty and consecutive-slow streak.
        /// Called by VoucherSyncController when entering cooldown mode so the
        /// next request starts with a clean backoff baseline.
        /// </summary>
        public void ResetThrottle()
        {
            System.Threading.Interlocked.Exchange(ref _extraDelayMs, 0);
            System.Threading.Interlocked.Exchange(ref _consecutiveSlowCount, 0);
            System.Threading.Interlocked.Exchange(ref _consecutiveFailures, 0);
            // A caller that has just seen Tally answer (e.g. a connection test) also closes
            // the circuit, so a Tally that was started a moment ago is usable at once.
            _circuitState = CircuitState.Closed;
            _probeInFlight = false;
            _warmingSuccesses = 0;
            _syncMonitor?.AddLog("Throttle reset — adaptive penalty cleared.", "INFO", "THROTTLE");
        }

        /// <summary>
        /// Returns "Stable", "Slow", or "Overloaded" based on current circuit + penalty state.
        /// </summary>
        public string GetHealthState()
        {
            if (_circuitState == CircuitState.Open) return "Overloaded";
            if (_extraDelayMs >= CooldownDelayMs || _consecutiveSlowCount >= CooldownTriggerCount) return "Overloaded";
            if (_extraDelayMs > 0 || _consecutiveFailures > 0) return "Slow";
            return "Stable";
        }

        private static bool TryBeginProbe()
        {
            if (_probeInFlight) return false;
            _probeInFlight = true;
            return true;
        }

        // ── Core send methods ──────────────────────────────────────────────────────

        public async Task<string?> SendEnvelopeAsync(string envelope)
        {
            FollowConfiguredEndpoint();
            if (IsCircuitOpen())
            {
                _syncMonitor?.AddLog(
                    $"Circuit {_circuitState} ({CircuitCooldownRemaining()}s remaining). Request blocked.",
                    "WARNING", "CIRCUIT");
                return null;
            }

            if (_circuitState == CircuitState.HalfOpen && !TryBeginProbe()) return null;

            if (envelope.Length < 5000) TryWriteDebugFile("tally_request.xml", envelope);

            if (_tallyGate.CurrentCount == 0)
            {
                _syncMonitor?.AddLog("Waiting for Tally Gate (sync)...", "DEBUG", "TALLY");
            }
            await _tallyGate.WaitAsync();
            string? endpoint = null; // where the request went, set just before it is sent
            try
            {
                var gap = (DateTime.UtcNow - _lastRequestCompletedAt).TotalMilliseconds;
                var delay = CurrentDelayMs();
                if (gap < delay) await Task.Delay((int)(delay - gap));

                var sw = System.Diagnostics.Stopwatch.StartNew();
                endpoint = ConfiguredEndpoint();
                using var request = NewTallyRequest(envelope);
                using var timeout = new CancellationTokenSource(RequestTimeout(export: false));
                var response = await _httpClient.SendAsync(request, timeout.Token);
                sw.Stop();
                _lastRequestCompletedAt = DateTime.UtcNow;

                if (!response.IsSuccessStatusCode) { RecordFailureWeighted(1, endpoint); return null; }

                var rawXml = await response.Content.ReadAsStringAsync();
                if (IsCurrentEndpoint(endpoint)) RecordResponseTime(sw.Elapsed); // pre-throttle on slowness
                RecordSuccess(endpoint);
                return SanitizeXml(rawXml);
            }
            catch (Exception ex)
            {
                RecordException(ex, RequestLabel(envelope), timeout: RequestTimeout(export: false), endpoint: endpoint);
                return null;
            }
            finally
            {
                _tallyGate.Release();
            }
        }

        /// <summary>
        /// Uses the 10-minute export client. Never use this for connection checks.
        /// </summary>
        private async Task<string?> SendExportEnvelopeAsync(string envelope)
        {
            FollowConfiguredEndpoint();
            if (IsCircuitOpen())
            {
                _syncMonitor?.AddLog(
                    $"Circuit {_circuitState} ({CircuitCooldownRemaining()}s remaining). Export blocked.",
                    "WARNING", "CIRCUIT");
                return null;
            }

            if (_circuitState == CircuitState.HalfOpen && !TryBeginProbe()) return null;

            if (envelope.Length < 5000) TryWriteDebugFile("tally_request.xml", envelope);

            await _tallyGate.WaitAsync();
            string? endpoint = null; // where the request went, set just before it is sent
            try
            {
                var gap   = (DateTime.UtcNow - _lastRequestCompletedAt).TotalMilliseconds;
                var delay = CurrentDelayMs();
                if (gap < delay) await Task.Delay((int)(delay - gap));

                var sw = System.Diagnostics.Stopwatch.StartNew();
                endpoint = ConfiguredEndpoint();
                using var request = NewTallyRequest(envelope);
                using var timeout = new CancellationTokenSource(RequestTimeout(export: true));
                var response = await _exportHttpClient.SendAsync(request, timeout.Token);
                sw.Stop();
                _lastRequestCompletedAt = DateTime.UtcNow;

                if (!response.IsSuccessStatusCode) { RecordFailureWeighted(1, endpoint); return null; }

                var rawXml = await response.Content.ReadAsStringAsync();
                if (IsCurrentEndpoint(endpoint)) RecordResponseTime(sw.Elapsed);
                RecordSuccess(endpoint);
                return SanitizeXml(rawXml);
            }
            catch (Exception ex)
            {
                RecordException(ex, RequestLabel(envelope), timeout: RequestTimeout(export: true), endpoint: endpoint);
                return null;
            }
            finally
            {
                _tallyGate.Release();
            }
        }

        // Same rules as every other Tally reply; keeps valid surrogate pairs, which the old copy dropped.
        private static string SanitizeXml(string? xml) => TallyXmlText.Clean(xml);

        private string GetStaticVariablesXml(string? fromDate = null, string? toDate = null, string? idList = null, bool includeExplode = false)
        {
            var company = SessionManager.Instance.TallyCompanyName?.Trim();
            
            // Critical Binding: Tally returns empty collections if the company context is missing or generic "None"
            var companyVar = !string.IsNullOrEmpty(company) && company != "None" && company != "Default Company"
                ? $"<SVCURRENTCOMPANY>{System.Security.SecurityElement.Escape(company)}</SVCURRENTCOMPANY>" 
                : "";
            
            // TYPE="Date" is required: without it Tally does not read the value as a date, and a
            // filter such as ($Date >= ##SVFROMDATE) matched every voucher, so each sync window
            // downloaded the whole company again. In Educational mode the range is widened to the
            // days Tally accepts (see TallyDates).
            var educational = _editionUrl == TallyUrl && _editionEducational;
            var (from, to) = TallyDates.ForRequest(fromDate, toDate, educational);
            var dateVars = "";
            if (!string.IsNullOrEmpty(from)) dateVars += $"<SVFROMDATE TYPE=\"Date\">{from}</SVFROMDATE>";
            if (!string.IsNullOrEmpty(to)) dateVars += $"<SVTODATE TYPE=\"Date\">{to}</SVTODATE>";

            var explodeVar = includeExplode ? "<EXPLODEFLAG>Yes</EXPLODEFLAG>" : "";
            var idVars = string.IsNullOrEmpty(idList) ? "" : $"<AccziteIdList>{idList}</AccziteIdList>";

            // Only SVFROMDATE/SVTODATE for export date range.
            // SVPERIODFROM/SVPERIODTO control the company financial period — overriding
            // them here resets Tally's active period and breaks $$IsBetween date filtering.
            return $@"
      <STATICVARIABLES>
        <SVEXPORTFORMAT>$$SysName:XML</SVEXPORTFORMAT>
        {dateVars}
        {companyVar}
        {explodeVar}
        {idVars}
      </STATICVARIABLES>";
        }

        private string BuildEnvelope(string reportName)
        {
            return $@"
<ENVELOPE>
  <HEADER><TALLYREQUEST>Export Data</TALLYREQUEST></HEADER>
  <BODY>
    <EXPORTDATA>
      <REQUESTDESC>
        <REPORTNAME>{reportName}</REPORTNAME>
        {GetStaticVariablesXml()}
      </REQUESTDESC>
    </EXPORTDATA>
  </BODY>
</ENVELOPE>";
        }

        private static bool ContainsElement(string? xml, string elementName)
        {
            if (string.IsNullOrWhiteSpace(xml) || HasLineError(xml)) return false;
            return xml.IndexOf($"<{elementName}", StringComparison.OrdinalIgnoreCase) >= 0;
        }

        private static bool HasLineError(string? xml)
        {
            return !string.IsNullOrWhiteSpace(xml) && xml.IndexOf("<LINEERROR>", StringComparison.OrdinalIgnoreCase) >= 0;
        }

        private static string? ExtractCompanyName(string? xml)
        {
            if (string.IsNullOrWhiteSpace(xml) || HasLineError(xml))
            {
                return null;
            }

            try
            {
                // Loose parsing allows illegal 0x04 chars from Tally to pass without crashing
                var settings = new System.Xml.XmlReaderSettings { CheckCharacters = false };
                using var stringReader = new System.IO.StringReader(xml!);
                using var reader = System.Xml.XmlReader.Create(stringReader, settings);
                var doc = XDocument.Load(reader);
                var currentCompany = doc.Descendants()
                    .FirstOrDefault(x => x.Name.LocalName.Equals("SVCURRENTCOMPANY", StringComparison.OrdinalIgnoreCase))
                    ?.Value
                    ?.Trim();

                if (!IsUnresolvedCompany(currentCompany))
                {
                    return currentCompany;
                }

                var companyTag = doc.Descendants()
                    .FirstOrDefault(x => x.Name.LocalName.Equals("COMPANYNAME", StringComparison.OrdinalIgnoreCase))
                    ?.Value
                    ?.Trim();

                if (!IsUnresolvedCompany(companyTag))
                {
                    return companyTag;
                }

                var companyNode = doc.Descendants()
                    .FirstOrDefault(x => x.Name.LocalName.Equals("COMPANY", StringComparison.OrdinalIgnoreCase));

                var companyName = companyNode?.Elements()
                    .FirstOrDefault(x => x.Name.LocalName.Equals("NAME", StringComparison.OrdinalIgnoreCase))
                    ?.Value
                    ?.Trim()
                    ?? companyNode?.Attributes()
                        .FirstOrDefault(x => x.Name.LocalName.Equals("NAME", StringComparison.OrdinalIgnoreCase))
                        ?.Value
                        ?.Trim();

                // No generic NAME fallback: in other responses the first NAME is a group or
                // voucher type ("Capital Account", "Attendance"), not the company.
                return IsUnresolvedCompany(companyName) ? null : companyName;
            }
            catch
            {
                return null;
            }
        }

        // ── High-level Master Fetchers ──

        public async Task<List<TallyMasterDto>> GetGroupsAsync() => await GetMasterCollectionAsync("List of Groups", "GROUP");
        public async Task<List<TallyMasterDto>> GetLedgersAsync() => await GetMasterCollectionAsync("AccziteLedgerMasters", "LEDGER");
        public async Task<List<TallyMasterDto>> GetVoucherTypesAsync() => await GetMasterCollectionAsync("List of Voucher Types", "VOUCHERTYPE");
        public async Task<List<TallyMasterDto>> GetUnitsAsync() => await GetMasterCollectionAsync("List of Units", "UNIT");
        public async Task<List<TallyMasterDto>> GetGodownsAsync() => await GetMasterCollectionAsync("List of Godowns", "GODOWN");
        public async Task<List<TallyMasterDto>> GetStockGroupsAsync() => await GetMasterCollectionAsync("List of Stock Groups", "STOCKGROUP");
        public async Task<List<TallyMasterDto>> GetStockItemsAsync() => await GetMasterCollectionAsync("List of Stock Items", "STOCKITEM");
        public async Task<List<TallyMasterDto>> GetCostCategoriesAsync() => await GetMasterCollectionAsync("List of Cost Categories", "COSTCATEGORY");
        public async Task<List<TallyMasterDto>> GetCostCentresAsync() => await GetMasterCollectionAsync("List of Cost Centres", "COSTCENTRE");

        /// <summary>
        /// Reads one master list. Throws when Tally cannot be reached or refuses, so a failed
        /// fetch is never mistaken for "no records" (which would also be remembered as done).
        /// </summary>
        private async Task<List<TallyMasterDto>> GetMasterCollectionAsync(string collectionId, string tagName)
        {
            var xml = await ExportCollectionXmlAsync(collectionId, isCollection: true);
            if (xml == null)
                throw new TallyRequestException($"Tally did not return {collectionId}.");

            // The caller logs the exception, so the reason (parser message, line, position and a
            // short excerpt) travels in it rather than being logged twice.
            var doc = TallyValue.LoadXml(xml, out var parseError)
                      ?? throw new TallyRequestException($"Tally returned unreadable XML for {collectionId} ({xml.Length:N0} characters): {parseError}");
            var lineError = TallyValue.LineError(doc);
            if (lineError != null)
                throw new TallyRequestException($"Tally refused {collectionId}: {lineError}");

            var result = new List<TallyMasterDto>();
            foreach (var node in doc.Descendants().Where(x => x.Name.LocalName.Equals(tagName, StringComparison.OrdinalIgnoreCase)))
            {
                var name = TallyValue.Get(node, "NAME");
                if (name.Length == 0) continue;

                var masterId = TallyValue.Get(node, "MASTERID");
                var guid = TallyValue.Get(node, "GUID");

                // Repeated child elements are allowed in Tally XML; keep the first of each.
                var properties = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                foreach (var child in node.Elements())
                {
                    if (!child.HasElements && !properties.ContainsKey(child.Name.LocalName))
                        properties[child.Name.LocalName] = TallyValue.Clean(child.Value);
                }

                result.Add(new TallyMasterDto
                {
                    Name = name,
                    Parent = TallyValue.Parent(TallyValue.Get(node, "PARENT")),
                    // GUID is unique across companies; MASTERID only within one company.
                    TallyMasterId = guid.Length > 0 ? guid : (masterId.Length > 0 ? masterId : name),
                    TallyAlterId = TallyValue.Long(TallyValue.Get(node, "ALTERID")),
                    Properties = properties
                });
            }
            return result;
        }

        private static string GetTallyValue(XElement node, string tag)
        {
            return node.Element(tag)?.Value 
                ?? node.Attribute(tag)?.Value 
                ?? node.Element(tag.ToUpper())?.Value 
                ?? node.Attribute(tag.ToUpper())?.Value 
                ?? string.Empty;
        }

        private static string GetValue(XElement node, string tag) => GetTallyValue(node, tag);
    }
}
