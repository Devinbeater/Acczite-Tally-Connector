using System.Diagnostics;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text.Json;
using Acczite20.Services;
using Acczite20.Services.Sync;

namespace Acczite.Engine.Licensing;

/// <summary>
/// Holds this installation's licence state, checks it with the Acczite server, and answers
/// "may we sync now?" for every sync entry point. The rules live in <see cref="LicenceDecider"/>.
///
/// Checks happen at sign-in, every 30 minutes (every 2 minutes after a failed check), before a
/// manual sync when the last check is older than 15 minutes, and on request (POST /license/refresh).
/// Every change to the decision is published to the UI as a "license" event.
/// </summary>
public sealed class LicenceService : IDisposable
{
    private static readonly TimeSpan CheckInterval = TimeSpan.FromMinutes(30);
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMinutes(2);
    public static readonly TimeSpan ManualStartMaxAge = TimeSpan.FromMinutes(15);
    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(10);

    private readonly EventHub _hub;
    private readonly SyncStateMonitor _monitor;
    private readonly IConfiguration _configuration;
    private readonly ILogger<LicenceService> _log;
    private readonly LicenceStore _store;
    private readonly IReadOnlyDictionary<string, ECDsa> _keys;
    private readonly Lazy<string> _deviceId;
    private readonly HttpClient _http = new() { Timeout = RequestTimeout };
    private readonly SemaphoreSlim _refreshGate = new(1, 1);
    private readonly CancellationTokenSource _stop = new();
    private readonly object _lock = new();

    // Monotonic anchor: while the engine runs, setting the computer's clock back does not move time back.
    private readonly DateTimeOffset _anchorWall = DateTimeOffset.UtcNow;
    private readonly long _anchorTicks = Stopwatch.GetTimestamp();

    private bool _signedIn;
    private string _organizationId = "";
    private LicenceCheckOutcome _outcome;
    private DateTimeOffset? _lastCheckAt;
    private DateTimeOffset? _lastVerifiedAt;
    private DateTimeOffset? _maxSeen;
    private ServerLicenceAnswer? _definite;
    private VerifiedStatement? _statement;
    private bool _definiteSinceSignIn;
    private bool _signInExpired;
    private string? _lastPublished;
    private string? _lastLoggedStatus;
    private int _loopStarted;

    public LicenceService(EventHub hub, SyncStateMonitor monitor, IConfiguration configuration, ILogger<LicenceService> log)
    {
        _hub = hub;
        _monitor = monitor;
        _configuration = configuration;
        _log = log;
        var folder = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "Acczite");
        _store = new LicenceStore(folder);
        _keys = LicenceKeys.Load(message => _log.LogWarning("{Message}", message));
        _deviceId = new Lazy<string>(() => DeviceIdentity.Compute(folder));

        if (_keys.Count == 0)
            _log.LogWarning("No licence signing keys are built into this engine; licences cannot be verified.");
        _log.LogInformation("Licence enforcement is {State}.", LicenceEnforcement.Enabled ? "ON" : "OFF (rollout: unverified licences are logged, not blocked)");
    }

    public string DeviceId => _deviceId.Value;

    /// <summary>The current decision. Cheap; never contacts the server.</summary>
    public LicenceDecision Current
    {
        get
        {
            lock (_lock) return DecideLocked();
        }
    }

    public void OnSignedIn()
    {
        lock (_lock)
        {
            _signedIn = true;
            _organizationId = CurrentOrganizationKey();
            _signInExpired = SessionManager.Instance.IsTrialExpired;
            _definiteSinceSignIn = false;
            _outcome = LicenceCheckOutcome.NotYet;
            _lastCheckAt = null;

            var (entry, maxSeen) = _store.Load(_organizationId);
            _maxSeen = Later(_maxSeen, maxSeen);
            _definite = entry?.Definite;
            _lastVerifiedAt = entry?.LastVerifiedAt;
            // A cached statement is only as good as its signature, checked again here.
            var check = LicenceStatementVerifier.Verify(entry?.Statement, _keys);
            _statement = check.Ok ? check.Statement : null;
        }

        Publish();
        StartLoop();
        _ = RefreshObservedAsync();
    }

    public void OnSignedOut()
    {
        lock (_lock)
        {
            _signedIn = false;
            _organizationId = "";
            _definite = null;
            _statement = null;
            _outcome = LicenceCheckOutcome.NotYet;
            _lastCheckAt = null;
            _lastVerifiedAt = null;
            _definiteSinceSignIn = false;
            _signInExpired = false;
        }
        Publish();
    }

    /// <summary>Checks with the server when the last check is older than <paramref name="maxAge"/>.</summary>
    public async Task EnsureFreshAsync(TimeSpan maxAge, CancellationToken ct)
    {
        DateTimeOffset? last;
        bool signedIn;
        lock (_lock)
        {
            last = _lastCheckAt;
            signedIn = _signedIn;
        }
        if (!signedIn) return;
        if (last is null || Now() - last.Value > maxAge) await RefreshAsync(ct);
    }

    /// <summary>Asks the server now and returns the resulting decision.</summary>
    public async Task<LicenceDecision> RefreshAsync(CancellationToken ct)
    {
        await _refreshGate.WaitAsync(ct);
        try
        {
            string organizationId;
            lock (_lock)
            {
                if (!_signedIn) return DecideLocked();
                organizationId = _organizationId;
            }

            var result = await FetchAsync(organizationId, ct);

            lock (_lock)
            {
                // Signed out or switched organisation while waiting: this answer is for someone else.
                if (!_signedIn || _organizationId != organizationId) return DecideLocked();

                var now = Now();
                _lastCheckAt = now;
                _outcome = result.Outcome;

                if (result.Outcome == LicenceCheckOutcome.Definite && result.Answer is not null)
                {
                    _definite = result.Answer;
                    _definiteSinceSignIn = true;
                    if (result.Answer.Status == LicenceStatus.Active)
                    {
                        _statement = result.Statement;
                        _lastVerifiedAt = now;
                    }
                    else
                    {
                        _statement = null;
                    }

                    // Keep the session flag in step for screens that still read it.
                    SessionManager.Instance.IsTrialExpired = result.Answer.Status is LicenceStatus.Expired or LicenceStatus.Revoked;

                    _store.Save(organizationId, new LicenceStore.Entry
                    {
                        Statement = _statement?.Raw,
                        Definite = _definite,
                        LastVerifiedAt = _lastVerifiedAt
                    }, _maxSeen);
                }

                if (result.Outcome != LicenceCheckOutcome.Definite)
                    _log.LogWarning("Licence check {Outcome}: {Error}", result.Outcome, result.Error);
            }
        }
        finally
        {
            _refreshGate.Release();
            Publish();
        }

        return Current;
    }

    private async Task RefreshObservedAsync()
    {
        try { await RefreshAsync(_stop.Token); }
        catch (OperationCanceledException) { }
        catch (Exception ex) { _log.LogError(ex, "Licence check failed unexpectedly"); }
    }

    private sealed record FetchResult(LicenceCheckOutcome Outcome, ServerLicenceAnswer? Answer, VerifiedStatement? Statement, string? Error);

    private async Task<FetchResult> FetchAsync(string organizationId, CancellationToken ct)
    {
        var token = SessionManager.Instance.JwtToken;
        if (string.IsNullOrWhiteSpace(token)) return new(LicenceCheckOutcome.Unreachable, null, null, "not signed in");

        var apiBase = (_configuration["ApiBaseUrl"] ?? "https://api.acczite.in").TrimEnd('/');
        try
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, $"{apiBase}/api/tally-connector/license");
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
            request.Headers.TryAddWithoutValidation("X-Acczite-Device-Id", DeviceId);
            request.Headers.TryAddWithoutValidation("X-Acczite-Device-Name", Environment.MachineName);

            using var response = await _http.SendAsync(request, ct);
            if (!response.IsSuccessStatusCode)
                return new(LicenceCheckOutcome.Unreachable, null, null, $"server returned {(int)response.StatusCode}");

            var body = await response.Content.ReadAsByteArrayAsync(ct);
            return Interpret(body, organizationId);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return new(LicenceCheckOutcome.Unreachable, null, null, "timed out");
        }
        catch (HttpRequestException ex)
        {
            return new(LicenceCheckOutcome.Unreachable, null, null, ex.Message);
        }
    }

    private FetchResult Interpret(byte[] body, string organizationId)
    {
        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object
                || !TryGet(root, "licence", out var licence) || licence.ValueKind != JsonValueKind.Object)
                return new(LicenceCheckOutcome.Invalid, null, null, "answer has no licence object");

            var status = Text(licence, "status");
            if (status is null || !LicenceStatus.FromServer.Contains(status))
                return new(LicenceCheckOutcome.Invalid, null, null, $"unknown licence status '{status}'");

            var answer = new ServerLicenceAnswer
            {
                Status = status,
                PlanName = Text(licence, "planName"),
                ExpiresAt = DateTimeOffset.TryParse(Text(licence, "expiresAt"), out var exp) ? exp : null,
                Reason = Text(licence, "reason"),
                DeviceLimit = Int(licence, "deviceLimit"),
                DevicesUsed = Int(licence, "devicesUsed"),
                RenewalWindowDays = Int(licence, "renewalWindowDays"),
                RenewUrl = HttpsOnly(Text(root, "renewUrl")),
                Packages = Packages(root),
                ReceivedAt = Now()
            };

            if (status != LicenceStatus.Active) return new(LicenceCheckOutcome.Definite, answer, null, null);

            // "Active" counts only with a correctly signed statement for this organisation and device.
            var check = LicenceStatementVerifier.Verify(Text(root, "authorization"), _keys);
            if (!check.Ok) return new(LicenceCheckOutcome.Invalid, null, null, check.Error);
            if (check.Statement!.OrganizationId != organizationId)
                return new(LicenceCheckOutcome.Invalid, null, null, "statement is for a different organisation");
            if (check.Statement.DeviceId != DeviceId)
                return new(LicenceCheckOutcome.Invalid, null, null, "statement is for a different device");

            return new(LicenceCheckOutcome.Definite, answer, check.Statement, null);
        }
        catch (JsonException)
        {
            return new(LicenceCheckOutcome.Invalid, null, null, "answer is not valid JSON");
        }
    }

    private static List<LicencePackage> Packages(JsonElement root)
    {
        var list = new List<LicencePackage>();
        if (!TryGet(root, "packages", out var packages) || packages.ValueKind != JsonValueKind.Array) return list;

        foreach (var p in packages.EnumerateArray())
        {
            if (p.ValueKind != JsonValueKind.Object) continue;
            var name = Text(p, "name");
            if (string.IsNullOrWhiteSpace(name)) continue;
            list.Add(new LicencePackage
            {
                Code = Text(p, "code") ?? name,
                Name = name,
                Description = Text(p, "description"),
                Price = TryGet(p, "price", out var price) && price.ValueKind == JsonValueKind.Number ? price.GetDecimal() : null,
                Currency = Text(p, "currency") ?? "INR",
                DurationMonths = Int(p, "durationMonths") ?? 0,
                DeviceLimit = Int(p, "deviceLimit"),
                Features = TryGet(p, "features", out var f) && f.ValueKind == JsonValueKind.Array
                    ? f.EnumerateArray().Where(x => x.ValueKind == JsonValueKind.String).Select(x => x.GetString()!).ToList()
                    : new List<string>(),
                PayUrl = HttpsOnly(Text(p, "payUrl"))
            });
        }
        return list;
    }

    private LicenceDecision DecideLocked()
    {
        var now = Now();
        _maxSeen = Later(_maxSeen, now);
        return LicenceDecider.Decide(new LicenceInputs
        {
            SignedIn = _signedIn,
            EnforcementEnabled = LicenceEnforcement.Enabled,
            Now = now,
            MaxSeen = _maxSeen,
            OrganizationId = _organizationId,
            DeviceId = _signedIn ? DeviceId : "",
            LastOutcome = _outcome,
            LastCheckAt = _lastCheckAt,
            LastVerifiedAt = _lastVerifiedAt,
            Definite = _definite,
            Statement = _statement,
            DefiniteSinceSignIn = _definiteSinceSignIn,
            SignInExpired = _signInExpired
        });
    }

    /// <summary>Sends the decision to the UI when anything in it changed, and notes status changes in the sync log.</summary>
    public void Publish()
    {
        var decision = Current;
        var json = JsonSerializer.Serialize(decision, EngineJson.Options);
        bool changed;
        lock (_lock)
        {
            changed = json != _lastPublished;
            _lastPublished = json;
        }
        if (!changed) return;

        _hub.Publish("license", decision);

        var summary = $"{decision.Status}{(decision.SyncAllowed ? "" : " (sync blocked)")}";
        if (summary != _lastLoggedStatus)
        {
            _lastLoggedStatus = summary;
            var level = decision.SyncAllowed ? (decision.WouldBlock ? "WARNING" : "INFO") : "WARNING";
            var detail = decision.WouldBlock ? " Enforcement is off, so syncing continues; it would be blocked once enforcement is on." : "";
            _monitor.AddLog($"Licence: {summary}. {decision.Reason ?? decision.BlockMessage}{detail}".Trim(), level, "LICENCE");
        }
    }

    private void StartLoop()
    {
        if (Interlocked.Exchange(ref _loopStarted, 1) == 1) return;
        _ = Task.Run(async () =>
        {
            var lastSavedMaxSeen = DateTimeOffset.MinValue;
            while (!_stop.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(TimeSpan.FromMinutes(1), _stop.Token);

                    bool due;
                    lock (_lock)
                    {
                        var interval = _outcome == LicenceCheckOutcome.Definite ? CheckInterval : RetryInterval;
                        due = _signedIn && (_lastCheckAt is null || Now() - _lastCheckAt.Value >= interval);
                    }
                    if (due) await RefreshAsync(_stop.Token);
                    else Publish(); // a grace period may have run out

                    var now = Now();
                    if (now - lastSavedMaxSeen > TimeSpan.FromMinutes(10))
                    {
                        _store.SaveMaxSeen(now);
                        lastSavedMaxSeen = now;
                    }
                }
                catch (OperationCanceledException) { }
                catch (Exception ex) { _log.LogError(ex, "Licence loop error"); }
            }
        });
    }

    private DateTimeOffset Now()
    {
        var monotonic = _anchorWall + Stopwatch.GetElapsedTime(_anchorTicks);
        var wall = DateTimeOffset.UtcNow;
        return wall > monotonic ? wall : monotonic;
    }

    private static DateTimeOffset? Later(DateTimeOffset? a, DateTimeOffset? b) =>
        a is null ? b : b is null ? a : (a > b ? a : b);

    /// <summary>The backend's organisation id (its database id), which the statement's "sub" must match.</summary>
    private static string CurrentOrganizationKey()
    {
        var s = SessionManager.Instance;
        return !string.IsNullOrWhiteSpace(s.OrganizationObjectId) ? s.OrganizationObjectId : s.OrganizationId.ToString();
    }

    private static bool TryGet(JsonElement e, string name, out JsonElement value)
    {
        value = default;
        return e.ValueKind == JsonValueKind.Object && e.TryGetProperty(name, out value);
    }

    private static string? Text(JsonElement e, string name) =>
        TryGet(e, name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static int? Int(JsonElement e, string name) =>
        TryGet(e, name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt32(out var n) ? n : null;

    private static string? HttpsOnly(string? url) =>
        Uri.TryCreate(url, UriKind.Absolute, out var uri) && uri.Scheme == Uri.UriSchemeHttps ? uri.ToString() : null;

    public void Dispose()
    {
        _stop.Cancel();
        _http.Dispose();
        foreach (var key in _keys.Values) key.Dispose();
    }
}
