using Acczite20.Data;
using Acczite20.Services;

namespace Acczite.Engine.Endpoints;

public sealed class ConfigEndpoints : IEndpointModule
{
    /// <summary>What the UI sends. A null password means "keep the saved one".</summary>
    public sealed class DbConfigInput
    {
        public string? DbType { get; set; }
        public string? Server { get; set; }
        public string? Port { get; set; }
        public string? Database { get; set; }
        public string? Username { get; set; }
        public string? Password { get; set; }
        public string? MongoUri { get; set; }
    }

    public void Map(IEndpointRouteBuilder app)
    {
        // The saved password and Mongo URI are never sent back to the UI.
        app.MapGet("/config/database", (ConfigStore store) =>
        {
            var cfg = store.LoadDb();
            return new
            {
                configured = cfg is not null && cfg.Validate() is null,
                dbType = cfg?.CanonicalType ?? "",
                server = cfg?.Server ?? "",
                port = cfg?.Port ?? "",
                database = cfg?.Database ?? "",
                username = cfg?.Username ?? "",
                hasPassword = !string.IsNullOrEmpty(cfg?.Password),
                hasMongoUri = !string.IsNullOrWhiteSpace(cfg?.MongoUri)
            };
        });

        app.MapPut("/config/database", (DbConfigInput body, ConfigStore store) =>
        {
            var cfg = Merge(body, store.LoadDb());
            var invalid = MongoNameConflict(cfg) ?? cfg.Validate();
            if (invalid is not null)
                return Results.Json(new { error = invalid }, EngineJson.Options, statusCode: 400);

            var persisted = store.SaveDb(cfg);
            return Results.Json(new { ok = true, persisted, database = cfg.ResolveDatabaseName() }, EngineJson.Options);
        });

        app.MapPost("/config/database/test", async (DbConfigInput body, ConfigStore store, CancellationToken ct) =>
        {
            var cfg = Merge(body, store.LoadDb());
            var conflict = MongoNameConflict(cfg);
            return conflict is null
                ? await DbProbe.RunAsync(cfg, ct)
                : new DbProbeResult(false, cfg.CanonicalType, null, new List<string>(), conflict);
        });

        // Tables / collections of the saved connection (the right-hand list on the sync screen).
        app.MapGet("/config/database/tables", async (ConfigStore store, CancellationToken ct) =>
        {
            var cfg = store.LoadDb();
            if (cfg is null)
                return new DbProbeResult(false, "", null, new List<string>(), "No database configured. Go to Settings.");
            return await DbProbe.RunAsync(cfg, ct);
        });

        // Creates the database and any missing Acczite tables for a SQL connection.
        app.MapPost("/config/database/ensure-schema", async (AppDbContext db, CancellationToken ct) =>
        {
            if (!SessionManager.Instance.IsConnected)
                return Results.Json(new { error = "No database configured." }, EngineJson.Options, statusCode: 400);
            try
            {
                var result = await DatabaseSchemaService.EnsureSchemaAsync(db, ct);
                return Results.Json(new { ok = result.Ok, message = result.Message }, EngineJson.Options);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return Results.Json(new { ok = false, message = DbProbe.Sanitize(ex.Message) }, EngineJson.Options);
            }
        });

        app.MapGet("/config/tally", (ConfigStore store) => store.LoadTally());

        app.MapPut("/config/tally", (TallyConfig body, ConfigStore store) =>
        {
            if (body.XmlPort is < 1 or > 65535 || body.OdbcPort is < 1 or > 65535)
                return Results.Json(new { error = "Ports must be between 1 and 65535." }, EngineJson.Options, statusCode: 400);

            var host = string.IsNullOrWhiteSpace(body.Host) ? "127.0.0.1" : body.Host.Trim();
            if (Uri.CheckHostName(host) == UriHostNameType.Unknown)
                return Results.Json(new { error = "Tally host must be a host name or IP address, without http:// or a port." }, EngineJson.Options, statusCode: 400);

            body.Host = host;
            body.HostingType = HostingTypes.Normalize(body.HostingType);
            store.SaveTally(body);
            return Results.Json(store.LoadTally(), EngineJson.Options);
        });
    }

    /// <summary>
    /// For MongoDB the database comes from the connection URI (what both database screens do).
    /// A separate name that is missing from the URI, or differs from it, is refused rather than
    /// silently ignored, so data never goes to a database the caller did not ask for.
    /// </summary>
    private static string? MongoNameConflict(DatabaseSettings cfg) =>
        cfg.IsMongo ? MongoDatabaseName.ConflictWithSeparateName(cfg.MongoUri, cfg.Database) : null;

    private static DatabaseSettings Merge(DbConfigInput body, DatabaseSettings? saved)
    {
        var sameTarget = saved is not null
            && string.Equals(saved.CanonicalType, (body.DbType ?? "").Trim(), StringComparison.OrdinalIgnoreCase);

        return new DatabaseSettings
        {
            DbType = body.DbType ?? "",
            Server = body.Server ?? "",
            Port = body.Port ?? "",
            Database = body.Database ?? "",
            Username = body.Username ?? "",
            // Secrets left blank by the UI keep their saved value, but only for the same database type.
            Password = body.Password ?? (sameTarget ? saved!.Password : ""),
            MongoUri = !string.IsNullOrWhiteSpace(body.MongoUri) ? body.MongoUri : (sameTarget ? saved!.MongoUri : "")
        };
    }
}
