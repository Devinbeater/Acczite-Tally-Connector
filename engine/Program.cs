using System.Net;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Acczite.Engine;
using Acczite.Engine.Endpoints;
using Acczite.Engine.Rpc;
using Acczite20.Core.Events;
using Acczite20.Services.History;
using Acczite20.Services.Integration;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;

// ── Process setup ────────────────────────────────────────────────────────────
// The desktop shell passes a per-user data directory; config and logs live there,
// never beside the executable.
var dataDir = Environment.GetEnvironmentVariable("ACCZITE_DATA_DIR");
if (!string.IsNullOrWhiteSpace(dataDir))
{
    Directory.CreateDirectory(dataDir);
    Directory.SetCurrentDirectory(dataDir);
}

var suppliedToken = Environment.GetEnvironmentVariable("ACCZITE_ENGINE_TOKEN");
var token = string.IsNullOrWhiteSpace(suppliedToken) ? Convert.ToHexString(RandomNumberGenerator.GetBytes(32)) : suppliedToken;
var tokenBytes = Encoding.UTF8.GetBytes(token);
var port = int.TryParse(Environment.GetEnvironmentVariable("ACCZITE_ENGINE_PORT"), out var requestedPort) ? requestedPort : 0;

AppDomain.CurrentDomain.UnhandledException += (_, e) => EngineLog.Crash(e.ExceptionObject as Exception, "UnhandledException");
TaskScheduler.UnobservedTaskException += (_, e) =>
{
    EngineLog.Crash(e.Exception, "UnobservedTaskException");
    e.SetObserved();
};

var builder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory
});

// Loopback only: the engine is never reachable from another machine.
builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, port));
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss "; });
builder.Services.Configure<Microsoft.Extensions.Logging.Console.ConsoleLoggerOptions>(o => o.LogToStandardErrorThreshold = LogLevel.Trace);
builder.Services.ConfigureHttpJsonOptions(o => EngineJson.Apply(o.SerializerOptions));
EngineServices.Configure(builder.Services);

var app = builder.Build();

// Event subscribers, as wired in the WPF App constructor.
EventQueueSubscriber.RegisterAll(app.Services);
TimelineEventSubscriber.RegisterAll(app.Services);
EventBus.OnHandlerError = (eventType, correlationId, ex) =>
    app.Logger.LogError(ex, "EventBus handler failed for {Event} ({Correlation})", eventType, correlationId);

app.Services.GetRequiredService<ConfigStore>().ApplyAllToSession();
app.Services.GetRequiredService<MonitorBridge>();

// ── Request pipeline ─────────────────────────────────────────────────────────
app.Use(async (ctx, next) =>
{
    // Requests carrying an Origin come from a web page, never from the desktop shell.
    if (ctx.Request.Headers.ContainsKey("Origin"))
    {
        ctx.Response.StatusCode = StatusCodes.Status403Forbidden;
        return;
    }

    var presented = Encoding.UTF8.GetBytes(ctx.Request.Headers["X-Acczite-Engine-Token"].ToString());
    if (!CryptographicOperations.FixedTimeEquals(presented, tokenBytes))
    {
        ctx.Response.StatusCode = StatusCodes.Status401Unauthorized;
        return;
    }

    try
    {
        await next();
    }
    catch (OperationCanceledException) when (ctx.RequestAborted.IsCancellationRequested)
    {
        // The UI went away mid-request; nothing to report.
    }
    catch (Exception ex)
    {
        app.Logger.LogError(ex, "Request failed: {Method} {Path}", ctx.Request.Method, ctx.Request.Path);
        if (!ctx.Response.HasStarted)
        {
            ctx.Response.StatusCode = ex is BadHttpRequestException bad ? bad.StatusCode : StatusCodes.Status500InternalServerError;
            await ctx.Response.WriteAsJsonAsync(new { error = DbProbe.Sanitize(ex.Message), type = ex.GetType().Name }, EngineJson.Options);
        }
    }
});

app.MapGet("/health", () => new
{
    ok = true,
    version = Assembly.GetExecutingAssembly().GetName().Version?.ToString(),
    pid = Environment.ProcessId,
    dataDirectory = Directory.GetCurrentDirectory()
});

app.MapGet("/rpc", (RpcRegistry registry, IServiceProvider services) => RpcDispatcher.Describe(registry, services));
app.MapPost("/rpc/{service}/{method}", (HttpContext ctx, string service, string method, RpcRegistry registry, IServiceScopeFactory scopes)
    => RpcDispatcher.InvokeAsync(ctx, service, method, registry, scopes));

foreach (var moduleType in Assembly.GetExecutingAssembly().GetTypes()
             .Where(t => typeof(IEndpointModule).IsAssignableFrom(t) && t is { IsAbstract: false, IsInterface: false })
             .OrderBy(t => t.Name))
{
    ((IEndpointModule)Activator.CreateInstance(moduleType)!).Map(app);
}

await app.StartAsync();

// Tell the parent which port was chosen. The token is echoed only when we had to generate it.
var address = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
var ready = new Dictionary<string, object> { ["port"] = new Uri(address).Port, ["pid"] = Environment.ProcessId };
if (string.IsNullOrWhiteSpace(suppliedToken)) ready["token"] = token;
Console.Out.WriteLine("ACCZITE_ENGINE_READY " + JsonSerializer.Serialize(ready));
Console.Out.Flush();

// Exit with the desktop shell: it holds our stdin open for as long as it lives.
if (Environment.GetEnvironmentVariable("ACCZITE_EXIT_ON_STDIN_CLOSE") == "1")
{
    _ = Task.Run(() =>
    {
        try { while (Console.In.Read() != -1) { } } catch { }
        app.Lifetime.StopApplication();
    });
}

await app.WaitForShutdownAsync();

internal static class EngineLog
{
    public static void Crash(Exception? ex, string kind)
    {
        try { File.AppendAllText("crash.log", $"[{DateTime.Now}] {kind}: {ex}\n\n"); } catch { }
    }
}
