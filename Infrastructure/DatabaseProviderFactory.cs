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
                // MongoDB is handled via MongoService, EF used as fallback cache
                builder.UseInMemoryDatabase("AccziteMongoCache");
            }
            else
            {
                throw new NotSupportedException($"Database provider '{dbType}' is not supported.");
            }
        }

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
