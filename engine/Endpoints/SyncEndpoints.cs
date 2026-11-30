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

        app.MapPost("/sync/start", (SyncStartRequest body, SyncRunner runner) =>
        {
            // An expired licence keeps the data readable but stops new syncs.
            if (SessionManager.Instance.IsTrialExpired)
                return Results.Json(new { error = "Your licence has expired. Renew it on the Subscription screen to sync again.", licenceExpired = true },
                    EngineJson.Options, statusCode: 402);

            var (started, runId, reason) = runner.Start(body);
            return started
                ? Results.Json(new { runId }, EngineJson.Options, statusCode: 202)
                : Results.Json(new { error = reason }, EngineJson.Options, statusCode: 409);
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

        app.MapPut("/sync/continuous", (ContinuousRequest body, ISyncControlService control, SyncStateMonitor monitor, MonitorBridge bridge) =>
        {
            var orgId = SessionManager.Instance.OrganizationId;
            if (orgId == Guid.Empty)
                return Results.Json(new { error = "No organization selected." }, EngineJson.Options, statusCode: 400);

            if (body.Enabled && SessionManager.Instance.IsTrialExpired)
                return Results.Json(new { error = SyncRunner.LicenceExpiredMessage, licenceExpired = true }, EngineJson.Options, statusCode: 402);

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
}
