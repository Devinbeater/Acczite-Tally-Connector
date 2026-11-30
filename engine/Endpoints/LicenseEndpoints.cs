using System.Net.Http.Headers;
using System.Text.Json;
using Acczite20.Services;

namespace Acczite.Engine.Endpoints;

/// <summary>
/// Licence status for the signed-in organisation.
///
/// The dates and packages come from the Acczite server (GET /api/tally-connector/license).
/// When the server has no such route, or cannot be reached, the only fact available is the
/// expired flag from sign-in, so the answer carries no date and no packages: nothing is invented here.
/// </summary>
public sealed class LicenseEndpoints : IEndpointModule
{
    private const string DefaultRenewUrl = "https://acczite.in";
    private const int ExpiringSoonDays = 15;

    public void Map(IEndpointRouteBuilder app)
    {
        app.MapGet("/license", async (HttpClient http, IConfiguration configuration, CancellationToken ct) =>
        {
            var session = SessionManager.Instance;
            if (!session.IsAuthenticated || string.IsNullOrWhiteSpace(session.JwtToken))
                return Results.Json(new { error = "Not signed in." }, EngineJson.Options, statusCode: 401);

            var apiBase = (configuration["ApiBaseUrl"] ?? "https://api.acczite.in").TrimEnd('/');
            var fromServer = await TryFetchAsync(http, apiBase, session.JwtToken!, ct);
            if (fromServer is not null)
            {
                // The server's answer is newer than the flag captured at sign-in.
                session.IsTrialExpired = fromServer.Status == "expired";
                return Results.Json(fromServer, EngineJson.Options);
            }

            return Results.Json(new LicenseStatus
            {
                Source = "account",
                Status = session.IsTrialExpired ? "expired" : "active",
                RenewUrl = DefaultRenewUrl
            }, EngineJson.Options);
        });
    }

    private static async Task<LicenseStatus?> TryFetchAsync(HttpClient http, string apiBase, string token, CancellationToken ct)
    {
        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(TimeSpan.FromSeconds(8));

            using var request = new HttpRequestMessage(HttpMethod.Get, $"{apiBase}/api/tally-connector/license");
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
            using var response = await http.SendAsync(request, timeout.Token);
            if (!response.IsSuccessStatusCode) return null;

            using var doc = JsonDocument.Parse(await response.Content.ReadAsStringAsync(timeout.Token));
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object) return null;
            if (!root.TryGetProperty("license", out var license) || license.ValueKind != JsonValueKind.Object) return null;

            var result = new LicenseStatus
            {
                Source = "server",
                PlanName = Text(license, "planName"),
                RenewUrl = SafeUrl(Text(root, "renewUrl")) ?? DefaultRenewUrl
            };

            if (DateTimeOffset.TryParse(Text(license, "expiresAt"), out var expires))
            {
                result.ExpiresAt = expires;
                // Whole days left; the day of expiry itself still counts as day 0, not expired.
                result.DaysLeft = (int)Math.Floor((expires - DateTimeOffset.UtcNow).TotalDays);
            }

            var serverStatus = (Text(license, "status") ?? "").Trim().ToLowerInvariant();
            var expired = serverStatus == "expired" || (result.ExpiresAt.HasValue && result.ExpiresAt.Value <= DateTimeOffset.UtcNow);
            result.Status = expired ? "expired"
                : result.DaysLeft is int d && d <= ExpiringSoonDays ? "expiring"
                : "active";

            if (root.TryGetProperty("packages", out var packages) && packages.ValueKind == JsonValueKind.Array)
            {
                foreach (var p in packages.EnumerateArray())
                {
                    if (p.ValueKind != JsonValueKind.Object) continue;
                    var name = Text(p, "name");
                    if (string.IsNullOrWhiteSpace(name)) continue;
                    result.Packages.Add(new LicensePackage
                    {
                        Code = Text(p, "code") ?? name,
                        Name = name,
                        Description = Text(p, "description"),
                        Price = p.TryGetProperty("price", out var price) && price.ValueKind == JsonValueKind.Number ? price.GetDecimal() : null,
                        Months = p.TryGetProperty("months", out var months) && months.ValueKind == JsonValueKind.Number ? months.GetInt32() : null,
                        PayUrl = SafeUrl(Text(p, "payUrl"))
                    });
                }
            }

            return result;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or JsonException or InvalidOperationException or FormatException)
        {
            if (ct.IsCancellationRequested) throw;
            return null;
        }
    }

    private static string? Text(JsonElement parent, string name) =>
        parent.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    /// <summary>Only https links are handed to the UI; it opens them in the user's browser.</summary>
    private static string? SafeUrl(string? url) =>
        Uri.TryCreate(url, UriKind.Absolute, out var uri) && uri.Scheme == Uri.UriSchemeHttps ? uri.ToString() : null;

    public sealed class LicenseStatus
    {
        /// <summary>"server" when the Acczite server supplied the details, "account" when only the sign-in flag is known.</summary>
        public string Source { get; set; } = "account";
        /// <summary>active | expiring | expired</summary>
        public string Status { get; set; } = "active";
        public string? PlanName { get; set; }
        public DateTimeOffset? ExpiresAt { get; set; }
        public int? DaysLeft { get; set; }
        public string RenewUrl { get; set; } = DefaultRenewUrl;
        public List<LicensePackage> Packages { get; set; } = new();
    }

    public sealed class LicensePackage
    {
        public string Code { get; set; } = "";
        public string Name { get; set; } = "";
        public string? Description { get; set; }
        public decimal? Price { get; set; }
        public int? Months { get; set; }
        public string? PayUrl { get; set; }
    }
}
