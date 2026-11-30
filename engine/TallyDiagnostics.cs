using System.Net;
using System.Net.Sockets;
using Acczite20.Services;
using Acczite20.Services.Sync;

namespace Acczite.Engine;

public sealed record DiagnosticStep(string Id, string Label, string Result, string Detail);

public sealed record DiagnosticReport(
    string Host, int Port, bool IsRemote, string Outcome, string Summary,
    List<DiagnosticStep> Steps, List<string> Companies, string? SelectedCompany);

/// <summary>
/// Checks the route to Tally one layer at a time. Each step is "ok", "warn", "fail" or "skipped";
/// Outcome is one of: ready, no-company, tally-error, not-tally, no-http, refused, blocked,
/// unreachable, unknown-host, busy.
/// </summary>
public static class TallyDiagnostics
{
    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(6);
    private static readonly HttpClient Http = new(new SocketsHttpHandler { UseProxy = false, AllowAutoRedirect = false })
    {
        Timeout = TimeSpan.FromSeconds(10)
    };

    public static async Task<DiagnosticReport> RunAsync(TallyXmlService tally, SyncStateMonitor monitor, CancellationToken ct)
    {
        var session = SessionManager.Instance;
        var host = session.TallyHost;
        var port = session.TallyXmlPort;
        var steps = new List<DiagnosticStep>();
        var companies = new List<string>();

        DiagnosticReport Done(string outcome, string summary)
        {
            foreach (var (id, label) in AllSteps)
                if (steps.All(s => s.Id != id)) steps.Add(new DiagnosticStep(id, label, "skipped", "Not checked because an earlier step failed."));
            return new DiagnosticReport(host, port, !IsLoopbackName(host), outcome, summary, steps, companies, session.TallyCompanyName);
        }

        // Tally answers one request at a time; probing during a sync would slow or break it.
        if (monitor.IsSyncing)
            return Done("busy", "A synchronization is running. Test the connection after it finishes.");

        // 1. Name → address
        IPAddress[] addresses;
        try
        {
            addresses = IPAddress.TryParse(host, out var literal)
                ? new[] { literal }
                : await Dns.GetHostAddressesAsync(host, ct);
            if (addresses.Length == 0) throw new SocketException((int)SocketError.HostNotFound);
            steps.Add(new("dns", StepLabels["dns"], "ok", IPAddress.TryParse(host, out _) ? "An IP address was entered." : $"{host} is {addresses[0]}."));
        }
        catch (Exception ex) when (ex is SocketException or ArgumentException)
        {
            steps.Add(new("dns", StepLabels["dns"], "fail", $"The name \"{host}\" could not be found."));
            session.IsTallyConnected = false;
            return Done("unknown-host", $"The server name \"{host}\" does not exist. Check the spelling, or use the IP address.");
        }

        // 2. TCP port
        var connect = await TryConnectAsync(addresses, port, ct);
        if (connect != SocketError.Success)
        {
            session.IsTallyConnected = false;
            if (connect == SocketError.ConnectionRefused)
            {
                steps.Add(new("port", StepLabels["port"], "fail", $"The computer answered, but nothing is listening on port {port}."));
                return Done("refused", IsLoopbackName(host)
                    ? $"Tally is not listening on port {port}. Start TallyPrime, then in F1 (Help) > Settings > Connectivity set \"TallyPrime acts as\" to Both or Server with port {port}."
                    : $"{host} is reachable, but nothing is listening on port {port}. Tally may be closed there, set to a different port, or another Tally session on that server may hold the port.");
            }

            if (connect is SocketError.NetworkUnreachable or SocketError.HostUnreachable)
            {
                steps.Add(new("port", StepLabels["port"], "fail", "There is no network route to that address."));
                return Done("unreachable", $"This computer has no route to {host}. If Tally is on a private network, connect the VPN first.");
            }

            steps.Add(new("port", StepLabels["port"], "fail", $"No answer on port {port} within {ConnectTimeout.TotalSeconds:0} seconds."));
            return Done("blocked", $"{host} did not answer on port {port}. A firewall is most likely blocking it: the hosting provider has to allow this computer's IP address on that port, or you need a VPN.");
        }
        steps.Add(new("port", StepLabels["port"], "ok", $"Port {port} accepted the connection."));

        // 3. Is it Tally? A plain GET makes Tally reply with a short "… Server is Running" message.
        string body;
        try
        {
            using var response = await Http.GetAsync($"http://{FormatHost(host)}:{port}/", ct);
            body = await response.Content.ReadAsStringAsync(ct);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or IOException && !ct.IsCancellationRequested)
        {
            steps.Add(new("http", StepLabels["http"], "fail", "The port is open but did not answer an HTTP request."));
            session.IsTallyConnected = false;
            return Done("no-http", $"Something accepted the connection on port {port} but did not reply. Tally may be busy or frozen, or the port belongs to another program.");
        }

        // e.g. "<RESPONSE>TallyPrime Server is Running</RESPONSE>"
        var looksLikeTally = body.Length < 2000
            && body.Contains("Tally", StringComparison.OrdinalIgnoreCase)
            && body.Contains("Running", StringComparison.OrdinalIgnoreCase);
        steps.Add(looksLikeTally
            ? new("http", StepLabels["http"], "ok", "Tally's HTTP server replied.")
            : new("http", StepLabels["http"], "warn", "A web server replied, but it did not identify itself as Tally."));

        // 4. Company. Earlier failures may have paused requests; the port just answered, so clear that.
        tally.ResetThrottle();
        var status = await tally.DetectTallyStatusAsync();
        session.IsTallyConnected = status is TallyConnectionStatus.RunningWithCompany or TallyConnectionStatus.RunningNoCompany;

        switch (status)
        {
            case TallyConnectionStatus.RunningWithCompany:
                companies = await tally.GetTallyCompaniesAsync();
                steps.Add(new("company", StepLabels["company"], "ok",
                    companies.Count > 0 ? $"{companies.Count} compan{(companies.Count == 1 ? "y" : "ies")} available." : "A company is open."));
                return Done("ready", $"Connected to Tally at {host}:{port} and a company is open.");

            case TallyConnectionStatus.RunningNoCompany:
                steps.Add(new("company", StepLabels["company"], "fail", "Tally is running but no company is open."));
                return Done("no-company", "Tally is running, but no company is open. Open the company in Tally and test again.");

            default:
                if (!looksLikeTally)
                {
                    steps.Add(new("company", StepLabels["company"], "fail", "The reply to a Tally request was not valid Tally data."));
                    return Done("not-tally", $"Port {port} on {host} belongs to a different program, not Tally. Check the port number in Tally's connectivity settings.");
                }
                steps.Add(new("company", StepLabels["company"], "fail", "Tally did not return valid data for a company request."));
                return Done("tally-error", "Tally answered, but its reply to a data request could not be read. Make sure a company is fully loaded and no dialog box is waiting in Tally.");
        }
    }

    private static readonly (string Id, string Label)[] AllSteps =
    {
        ("dns", "Find the server"),
        ("port", "Reach the Tally port"),
        ("http", "Tally HTTP server"),
        ("company", "Company open in Tally")
    };

    private static readonly Dictionary<string, string> StepLabels = AllSteps.ToDictionary(s => s.Id, s => s.Label);

    private static async Task<SocketError> TryConnectAsync(IPAddress[] addresses, int port, CancellationToken ct)
    {
        var last = SocketError.TimedOut;
        foreach (var address in addresses.Take(3))
        {
            using var socket = new Socket(address.AddressFamily, SocketType.Stream, ProtocolType.Tcp);
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(ConnectTimeout);
            try
            {
                await socket.ConnectAsync(new IPEndPoint(address, port), timeout.Token);
                return SocketError.Success;
            }
            catch (SocketException ex)
            {
                last = ex.SocketErrorCode;
                if (last == SocketError.ConnectionRefused) return last;
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                last = SocketError.TimedOut;
            }
        }
        return last;
    }

    private static bool IsLoopbackName(string host) =>
        string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase)
        || (IPAddress.TryParse(host, out var ip) && IPAddress.IsLoopback(ip));

    private static string FormatHost(string host) =>
        IPAddress.TryParse(host, out var ip) && ip.AddressFamily == AddressFamily.InterNetworkV6 ? $"[{host}]" : host;
}
