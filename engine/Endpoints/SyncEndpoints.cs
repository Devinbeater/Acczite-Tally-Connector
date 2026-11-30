using Acczite.Engine.Licensing;
using Acczite20.Services;
using Acczite20.Services.Sync;

namespace Acczite.Engine.Endpoints;

public sealed class SyncEndpoints : IEndpointModule
{
    public sealed record ContinuousRequest(bool Enabled);

    public void Map(IEndpointRouteBuilder app)
    {
        app.MapGet("/sync/state", (MonitorBridge bridge) => bridge.Capture());

        app.MapGet("/sync/logs", (SyncStateMonitor monitor) => monitor.SnapshotLogs().Select(MonitorBridge.LogDto));

        app.MapPost("/sync/start", async (SyncStartRequest body, SyncRunner runner, LicenceService licence, CancellationToken ct) =>
        {
            // A licence that does not allow syncing keeps the data readable but stops new syncs.
            await licence.EnsureFreshAsync(LicenceService.ManualStartMaxAge, ct);
            return ToResult(runner.Start(body));
        });

        app.MapPost("/sync/cancel", (SyncRunner runner) =>
        {
            runner.Cancel();
            return new { ok = true };
        });

        app.MapPost("/sync/pause", async (ISyncControlService control, MonitorBridge bridge) =>
        {
            var orgId = SessionManager.Instance.OrganizationId;
            if (orgId != Guid.Empty) await control.PauseAsync(orgId);
            bridge.MarkDirty();
            return new { ok = true };
        });

        app.MapPost("/sync/resume", (ISyncControlService control, MonitorBridge bridge) =>
        {
            var orgId = SessionManager.Instance.OrganizationId;
            if (orgId != Guid.Empty) control.Resume(orgId);
            bridge.MarkDirty();
            return new { ok = true };
        });

        app.MapPut("/sync/continuous", async (ContinuousRequest body, ISyncControlService control, SyncStateMonitor monitor, MonitorBridge bridge, LicenceService licence, CancellationToken ct) =>
        {
            var orgId = SessionManager.Instance.OrganizationId;
            if (orgId == Guid.Empty)
                return Results.Json(new { error = "No organization selected." }, EngineJson.Options, statusCode: 400);

            if (body.Enabled)
            {
                await licence.EnsureFreshAsync(LicenceService.ManualStartMaxAge, ct);
                var decision = licence.Current;
                if (!decision.SyncAllowed)
                    return LicenceRefusal(decision.BlockMessage, decision.Status);
            }

            control.GetState(orgId).IsContinuous = body.Enabled;
            monitor.AddLog($"Continuous Sync switched to {(body.Enabled ? "ENABLED" : "DISABLED")}", "INFO", "CONFIG");
            bridge.MarkDirty();
            return Results.Json(new { isContinuous = body.Enabled }, EngineJson.Options);
        });

        // Server-sent events: sync state, log lines and sync results.
        app.MapGet("/events", async (HttpContext ctx, EventHub hub, MonitorBridge bridge) =>
        {
            ctx.Response.Headers.ContentType = "text/event-stream";
            ctx.Response.Headers.CacheControl = "no-cache";
            ctx.Response.Headers["X-Accel-Buffering"] = "no";

            var (id, reader) = hub.Subscribe();
            try
            {
                await WriteAsync(ctx, new EngineEvent("state", bridge.Capture()));
                await foreach (var ev in reader.ReadAllAsync(ctx.RequestAborted))
                    await WriteAsync(ctx, ev);
            }
            catch (OperationCanceledException) { }
            finally
            {
                hub.Unsubscribe(id);
            }
        });
    }

    private static async Task WriteAsync(HttpContext ctx, EngineEvent ev)
    {
        var json = System.Text.Json.JsonSerializer.Serialize(ev.Data, EngineJson.Options);
        await ctx.Response.WriteAsync($"event: {ev.Type}\ndata: {json}\n\n", ctx.RequestAborted);
        await ctx.Response.Body.FlushAsync(ctx.RequestAborted);
    }

    /// <summary>202 when started; 402 when the licence refused it; 409 for any other refusal.</summary>
    public static IResult ToResult(SyncStartResult result) =>
        result.Started ? Results.Json(new { runId = result.RunId }, EngineJson.Options, statusCode: 202)
        : result.LicenceBlocked ? LicenceRefusal(result.Reason, result.LicenceStatus)
        : Results.Json(new { error = result.Reason }, EngineJson.Options, statusCode: 409);

    /// <summary>"licenceExpired" means "blocked by the licence" for every status; licenceStatus says which.</summary>
    public static IResult LicenceRefusal(string? message, string? status) =>
        Results.Json(new { error = message, licenceExpired = true, licenceStatus = status }, EngineJson.Options, statusCode: 402);

}
