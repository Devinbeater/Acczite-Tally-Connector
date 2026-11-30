using System.Data.Odbc;
using System.Text.RegularExpressions;
using Acczite20.Services;

namespace Acczite.Engine.Endpoints;

public sealed class TallyEndpoints : IEndpointModule
{
    public sealed record CompanyRequest(string? Name);

    public void Map(IEndpointRouteBuilder app)
    {
        // Three-state detection used by Settings → "Test XML".
        app.MapPost("/tally/test-xml", async (TallyXmlService tally) =>
        {
            var session = SessionManager.Instance;
            var status = await tally.DetectTallyStatusAsync();
            var companies = new List<string>();

            session.IsTallyConnected = status is TallyConnectionStatus.RunningWithCompany or TallyConnectionStatus.RunningNoCompany;
            if (status == TallyConnectionStatus.RunningWithCompany)
                companies = await tally.GetTallyCompaniesAsync();

            return new
            {
                status = status.ToString(),
                host = session.TallyHost,
                port = session.TallyXmlPort,
                companies,
                selectedCompany = session.TallyCompanyName
            };
        });

        // Step-by-step connection check, so a remote or hosted Tally that does not answer
        // can be told apart: wrong name, blocked port, Tally not running, or no company open.
        app.MapPost("/tally/diagnose", (TallyXmlService tally, Acczite20.Services.Sync.SyncStateMonitor monitor, CancellationToken ct)
            => TallyDiagnostics.RunAsync(tally, monitor, ct));

        app.MapPost("/tally/test-odbc", async (CancellationToken ct) =>
        {
            var session = SessionManager.Instance;
            foreach (var driver in new[] { "Tally ODBC Driver64", "Tally ODBC Driver" })
            {
                try
                {
                    await using var conn = new OdbcConnection($"Driver={{{driver}}};Server={session.TallyHost};Port={session.TallyOdbcPort};");
                    await conn.OpenAsync(ct);
                    session.IsTallyConnected = true;
                    return new { ok = true, port = session.TallyOdbcPort, driver, message = (string?)null };
                }
                catch (OperationCanceledException) { throw; }
                catch { /* try the 32-bit driver next */ }
            }

            return new { ok = false, port = session.TallyOdbcPort, driver = "", message = (string?)"ODBC connection failed." };
        });

        app.MapPost("/tally/company", (CompanyRequest body) =>
        {
            SessionManager.Instance.TallyCompanyName = string.IsNullOrWhiteSpace(body.Name) ? null : body.Name.Trim();
            return new { selectedCompany = SessionManager.Instance.TallyCompanyName };
        });

        app.MapPost("/tally/direction", (DirectionRequest body) =>
        {
            SessionManager.Instance.SyncDirection = body.Direction is >= 0 and <= 2 ? body.Direction : 0;
            return new { syncDirection = SessionManager.Instance.SyncDirection };
        });

        // Companies + collections + counts, as loaded by the sync setup screen.
        // Pass ?company= to switch company and reload collections only.
        app.MapGet("/tally/collections", async (string? company, TallyXmlService tally) =>
        {
            var session = SessionManager.Instance;
            var companies = new List<string>();
            var collections = new List<object>();
            string companyName = "None";

            try
            {
                var running = await tally.IsTallyRunningAsync();
                session.IsTallyConnected = running;
                if (!running)
                    return Result(false, "Tally is not running. Start TallyPrime and try again.", companyName, companies, collections);

                if (!string.IsNullOrWhiteSpace(company))
                {
                    companyName = company.Trim();
                    session.TallyCompanyName = companyName;
                }
                else
                {
                    companies = await tally.GetTallyCompaniesAsync();
                    var active = await tally.GetCurrentCompanyNameAsync();
                    if (active != "None" && !companies.Contains(active)) companies.Insert(0, active);

                    if (companies.Count > 0)
                    {
                        if (active != "None") companyName = active;
                        else
                        {
                            var remembered = session.TallyCompanyName;
                            companyName = !string.IsNullOrEmpty(remembered) && companies.Contains(remembered) ? remembered : companies[0];
                        }
                        session.TallyCompanyName = companyName;
                    }
                }

                // "Day Book" and "Daybook" style duplicates collapse to one entry.
                var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var names = (await tally.GetTallyCollectionsAsync())
                    .Select(c => Regex.Replace(c.Trim(), @"\s+", " "))
                    .Where(c => seen.Add(c))
                    .ToList();

                if (names.Count == 0)
                    return Result(true, "No collections found. Open a company in Tally first.", companyName, companies, collections);

                var counts = await tally.GetMultiCollectionCountsAsync(names);
                collections.AddRange(names.Select(n => (object)new { name = n, count = counts.TryGetValue(n, out var c) ? c : (int?)null }));

                return Result(true, $"Found {names.Count} available collections from Tally.", companyName, companies, collections);
            }
            catch (Exception ex)
            {
                session.IsTallyConnected = false;
                return Result(false, $"Error connecting to Tally: {ex.Message}", companyName, companies, collections);
            }
        });

        app.MapGet("/tally/fields", async (string collection, TallyXmlService tally) =>
            new { collection, fields = await tally.GetCollectionFieldsAsync(collection) });
    }

    public sealed record DirectionRequest(int Direction);

    private static object Result(bool connected, string status, string company, List<string> companies, List<object> collections) => new
    {
        connected,
        statusMessage = status,
        companyName = company,
        companies,
        collections
    };
}
