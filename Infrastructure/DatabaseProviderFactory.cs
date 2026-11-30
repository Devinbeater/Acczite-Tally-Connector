using System;
using System.Collections.Concurrent;
using Microsoft.EntityFrameworkCore;

namespace Acczite20.Infrastructure
{
    public static class DatabaseProviderFactory
    {
        // ServerVersion.AutoDetect opens a connection each time. Remember the answer per
        // connection string so creating a DbContext doesn't hit the server every time.
        private static readonly ConcurrentDictionary<string, ServerVersion> MySqlVersions = new();

        public static void Configure(DbContextOptionsBuilder builder, string dbType, string connectionString)
        {
            if (string.IsNullOrWhiteSpace(connectionString)) return;

            if (dbType.Equals("SQL Server", StringComparison.OrdinalIgnoreCase))
            {
                builder.UseSqlServer(connectionString, options =>
                {
                    options.EnableRetryOnFailure(5, TimeSpan.FromSeconds(10), null);
                });
            }
            else if (dbType.Equals("MySQL", StringComparison.OrdinalIgnoreCase))
            {
                builder.UseMySql(connectionString, GetMySqlServerVersion(connectionString), options =>
                {
                    options.EnableRetryOnFailure(5, TimeSpan.FromSeconds(10), null);
                });
            }
            else if (dbType.Equals("MongoDB", StringComparison.OrdinalIgnoreCase))
            {
                // MongoDB data is written by MongoService. EF's in-memory store only remembers sync
                // state: the master-list fingerprints and the ledgers the voucher sync looks up. It
                // must belong to one MongoDB database. A single shared store made a sync into a second
                // database (chosen without restarting the app) skip every master list as "unchanged",
                // so that database got vouchers but no ledgers, groups or voucher types.
                builder.UseInMemoryDatabase(MongoCacheName(connectionString));
            }
            else
            {
                throw new NotSupportedException($"Database provider '{dbType}' is not supported.");
            }
        }

        /// <summary>Name of the in-memory store kept for one MongoDB database (no credentials in it).</summary>
        public static string MongoCacheName(string connectionString) =>
            "AccziteMongoCache:" + Acczite20.Services.MongoDatabaseName.Identity(connectionString);

        private static ServerVersion GetMySqlServerVersion(string connectionString)
        {
            if (MySqlVersions.TryGetValue(connectionString, out var known))
                return known;

            try
            {
                var detected = ServerVersion.AutoDetect(connectionString);
                MySqlVersions[connectionString] = detected;
                return detected;
            }
            catch
            {
                // Server unreachable right now: assume MySQL 8 so the context can still be built.
                // The real connection error then shows where the query runs. Not cached, so the
                // next context tries to detect the version again.
                return new MySqlServerVersion(new Version(8, 0, 21));
            }
        }
    }
}
