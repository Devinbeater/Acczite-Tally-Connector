using Acczite.Engine.Licensing;
using Acczite20.Services;

namespace Acczite.Engine.Endpoints;

/// <summary>
/// Licence status for the signed-in organisation, as decided by the engine.
/// The shape is section 5 of docs/LICENSING-CONTRACT.md. The UI only displays it:
/// "syncAllowed" is the engine's decision and is enforced by the engine on every sync start.
/// Changes are also pushed as "license" events on /events.
/// </summary>
public sealed class LicenseEndpoints : IEndpointModule
{
    public void Map(IEndpointRouteBuilder app)
    {
        // The current decision, without contacting the server.
        app.MapGet("/license", (LicenceService licence) =>
            SessionManager.Instance.IsAuthenticated
                ? Results.Json(licence.Current, EngineJson.Options)
                : Results.Json(new { error = "Not signed in." }, EngineJson.Options, statusCode: 401));

        // Ask the server now, e.g. after paying in the browser.
        app.MapPost("/license/refresh", async (LicenceService licence, CancellationToken ct) =>
            SessionManager.Instance.IsAuthenticated
                ? Results.Json(await licence.RefreshAsync(ct), EngineJson.Options)
                : Results.Json(new { error = "Not signed in." }, EngineJson.Options, statusCode: 401));
    }
}
