using Acczite20.Services;

namespace Acczite.Engine.Endpoints;

public sealed class SessionEndpoints : IEndpointModule
{
    public sealed record LoginRequest(string? Identifier, string? Password);
    public sealed record OrganizationRequest(string? Id, string? Name);

    public void Map(IEndpointRouteBuilder app)
    {
        app.MapGet("/session", (SessionFacade session) => session.Snapshot());

        app.MapPost("/session/restore", (SessionFacade session, CancellationToken ct) => session.RestoreAsync(ct));

        app.MapPost("/session/login", async (LoginRequest body, SessionFacade session) =>
        {
            if (string.IsNullOrWhiteSpace(body.Identifier) || string.IsNullOrWhiteSpace(body.Password))
                return Results.Json(new { error = "Please enter both Email/Phone and Password." }, EngineJson.Options, statusCode: 400);

            try
            {
                return Results.Json(await session.LoginAsync(body.Identifier, body.Password), EngineJson.Options);
            }
            catch (Exception ex)
            {
                // AuthenticationService reports bad credentials and network failures as exceptions,
                // with the raw HTTP response in the message. Give the user something readable.
                var raw = ex.Message;
                var network = raw.StartsWith("Network connection failed", StringComparison.OrdinalIgnoreCase);
                var rejected = raw.StartsWith("HTTP 400", StringComparison.Ordinal) || raw.StartsWith("HTTP 401", StringComparison.Ordinal)
                    || raw.StartsWith("HTTP 403", StringComparison.Ordinal) || raw.StartsWith("HTTP 404", StringComparison.Ordinal);
                var message = network ? "Could not reach the Acczite server. Check your internet connection and try again."
                    : rejected ? "The email/phone or password is incorrect."
                    : "Sign-in failed because the Acczite server returned an error. Please try again shortly.";
                return Results.Json(new { error = message, network }, EngineJson.Options, statusCode: network ? 502 : 401);
            }
        });

        app.MapPost("/session/logout", (SessionFacade session, SyncRunner runner) =>
        {
            runner.Cancel();
            return session.Logout();
        });

        // Same behaviour as the organisation switcher in the WPF header.
        app.MapPost("/session/organization", async (OrganizationRequest body, SessionFacade facade) =>
        {
            if (string.IsNullOrWhiteSpace(body.Id))
                return Results.Json(new { error = "Organization id is required." }, EngineJson.Options, statusCode: 400);

            var session = SessionManager.Instance;
            if (Guid.TryParse(body.Id, out var guid))
            {
                session.OrganizationId = guid;
                session.OrganizationObjectId = string.Empty;
            }
            else
            {
                session.OrganizationObjectId = body.Id;
                session.OrganizationId = SessionFacade.ToDeterministicGuid(body.Id);
            }

            if (!string.IsNullOrWhiteSpace(body.Name)) session.OrganizationName = body.Name;
            await facade.PersistAsync();
            facade.OnOrganizationChanged();
            return Results.Json(facade.Snapshot(), EngineJson.Options);
        });
    }
}
