using System;
using MongoDB.Driver;

namespace Acczite20.Services
{
    /// <summary>
    /// Thrown when MongoDB work is asked for but cannot be done safely: no MongoDB connection
    /// is configured, or no organisation is selected to scope the data to.
    /// </summary>
    public sealed class MongoNotReadyException : InvalidOperationException
    {
        public MongoNotReadyException(string message) : base(message)
        {
        }
    }

    /// <summary>
    /// Hands out a MongoClient for the URI the user saved. When the user saves a different URI,
    /// the next call builds a client for it; there is no default server.
    /// </summary>
    public sealed class MongoClientProvider
    {
        private readonly object _gate = new();
        private string? _uri;
        private IMongoClient? _client;

        /// <summary>The saved MongoDB URI, or null when the configured database is not MongoDB.</summary>
        public static string? CurrentUri
        {
            get
            {
                var session = SessionManager.Instance;
                return string.Equals(session.SelectedDatabaseType, DatabaseSettings.MongoDb, StringComparison.OrdinalIgnoreCase)
                    && !string.IsNullOrWhiteSpace(session.ConnectionString)
                        ? session.ConnectionString
                        : null;
            }
        }

        public bool IsConfigured => CurrentUri != null;

        public IMongoClient GetClient()
        {
            var uri = CurrentUri ?? throw new MongoNotReadyException(
                "MongoDB is not configured. Open Settings → Database Configuration, choose MongoDB and enter your connection URI.");

            lock (_gate)
            {
                if (_client == null || !string.Equals(_uri, uri, StringComparison.Ordinal))
                {
                    _client = new MongoClient(uri);
                    _uri = uri;
                }
                return _client;
            }
        }
    }
}
