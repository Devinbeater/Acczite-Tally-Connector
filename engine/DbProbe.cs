using Acczite20.Services;
using Microsoft.Data.SqlClient;
using MongoDB.Bson;
using MongoDB.Driver;
using MySqlConnector;

namespace Acczite.Engine;

public sealed record DbProbeResult(bool Ok, string Engine, string? Database, List<string> Tables, string? Message);

/// <summary>Connection test + table listing, ported from the WPF database screens.</summary>
public static class DbProbe
{
    public static async Task<DbProbeResult> RunAsync(DatabaseSettings cfg, CancellationToken ct)
    {
        var tables = new List<string>();
        try
        {
            var invalid = cfg.Validate();
            if (invalid is not null)
                return new(false, cfg.CanonicalType, null, tables, invalid);

            if (cfg.IsMongo)
            {
                var settings = MongoClientSettings.FromConnectionString(cfg.BuildConnectionString());
                settings.ServerSelectionTimeout = TimeSpan.FromSeconds(10);
                var client = new MongoClient(settings);
                await client.GetDatabase("admin").RunCommandAsync((Command<BsonDocument>)"{ping:1}", cancellationToken: ct);

                var target = cfg.ResolveDatabaseName();

                var names = await (await client.GetDatabase(target).ListCollectionNamesAsync(cancellationToken: ct)).ToListAsync(ct);
                tables.AddRange(MongoService.FilterRelevantCollections(names));
                return new(true, "MongoDB", target, tables,
                    tables.Count == 0 ? "No supported accounting, HR, payroll, products, or inventory collections found." : null);
            }

            if (cfg.IsSqlServer)
            {
                await using var conn = new SqlConnection(cfg.BuildConnectionString());
                await conn.OpenAsync(ct);
                await using var cmd = new SqlCommand("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE'", conn);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct)) tables.Add(reader.GetString(0));
                return new(true, "SQL Server", cfg.ResolveDatabaseName(), tables, tables.Count == 0 ? "No tables found." : null);
            }

            if (cfg.IsMySql)
            {
                await using var conn = new MySqlConnection(cfg.BuildConnectionString());
                await conn.OpenAsync(ct);
                await using var cmd = new MySqlCommand("SHOW TABLES", conn);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct)) tables.Add(reader.GetString(0));
                return new(true, "MySQL", cfg.ResolveDatabaseName(), tables, tables.Count == 0 ? "No tables found." : null);
            }

            return new(false, cfg.DbType, null, tables, $"Unsupported database type '{cfg.DbType}'.");
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            return new(false, cfg.DbType, null, tables, Sanitize(ex.Message));
        }
    }

    /// <summary>Never echo a connection string (and its password) back to the UI.</summary>
    public static string Sanitize(string message)
    {
        if (message.Contains("mongodb://", StringComparison.OrdinalIgnoreCase)
            || message.Contains("mongodb+srv://", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Server=", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Password=", StringComparison.OrdinalIgnoreCase)
            || message.Contains("Pwd=", StringComparison.OrdinalIgnoreCase))
        {
            return "Connection failed. Please check the connection details.";
        }
        return message;
    }
}
