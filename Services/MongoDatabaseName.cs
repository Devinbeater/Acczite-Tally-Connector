using System;
using MongoDB.Driver;

namespace Acczite20.Services
{
    /// <summary>
    /// Which MongoDB database Acczite writes to. Both the Electron and the WPF database screens
    /// take it from the connection URI ("mongodb://host:27017/acczite" → "acczite"), and use
    /// acczite_master when the URI names none.
    /// </summary>
    public static class MongoDatabaseName
    {
        public const string Default = "acczite_master";

        /// <summary>The database named in the URI path, or null when there is none or the URI is not valid.</summary>
        public static string? FromUri(string? uri)
        {
            if (string.IsNullOrWhiteSpace(uri)) return null;
            try
            {
                var name = MongoUrl.Create(uri.Trim()).DatabaseName;
                return string.IsNullOrWhiteSpace(name) ? null : name;
            }
            catch
            {
                return null;
            }
        }

        /// <summary>The database to use: the one in the URI, otherwise <see cref="Default"/>.</summary>
        public static string Resolve(string? uri) => FromUri(uri) ?? Default;

        /// <summary>
        /// Which database the URI points at, without credentials or options:
        /// "mongodb://host1:27017,host2:27017/acczite". Two URIs for the same database give the same
        /// value; a different server or database gives a different one.
        /// </summary>
        public static string Identity(string? uri)
        {
            try
            {
                var url = MongoUrl.Create(uri!.Trim());
                var servers = string.Join(",", System.Linq.Enumerable.OrderBy(
                    System.Linq.Enumerable.Select(url.Servers, s => $"{s.Host.ToLowerInvariant()}:{s.Port}"),
                    s => s, StringComparer.Ordinal));
                var scheme = url.Scheme == MongoDB.Driver.Core.Configuration.ConnectionStringScheme.MongoDBPlusSrv ? "mongodb+srv" : "mongodb";
                return $"{scheme}://{servers}/{Resolve(uri)}";
            }
            catch
            {
                return Resolve(uri);
            }
        }

        /// <summary>
        /// A separate database name given with a MongoDB URI used to be accepted and then ignored,
        /// so data silently went to the URI's database (or acczite_master) instead of the one asked
        /// for. Returns why such a name cannot be used, or null when there is none or it matches the URI.
        /// </summary>
        public static string? ConflictWithSeparateName(string? uri, string? separateName)
        {
            var requested = separateName?.Trim();
            if (string.IsNullOrEmpty(requested)) return null;

            var inUri = FromUri(uri);
            if (inUri == null)
                return $"For MongoDB the database is named in the connection URI, for example mongodb://host:27017/{requested}. " +
                       $"Put \"{requested}\" there; a separate database name is not used, and without one in the URI data would go to {Default}.";

            return string.Equals(inUri, requested, StringComparison.Ordinal)
                ? null
                : $"The connection URI names the database \"{inUri}\", but \"{requested}\" was also given. Use one name, in the URI.";
        }
    }
}
