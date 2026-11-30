using System;
using System.IO;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using MongoDB.Driver;
using MySqlConnector;

namespace Acczite20.Services
{
    /// <summary>
    /// The database the user entered on the Database Configuration page.
    /// The app has no built-in server or login: until the user saves one, there is no database.
    /// </summary>
    public sealed class DatabaseSettings
    {
        public const string MySql = "MySQL";
        public const string SqlServer = "SQL Server";
        public const string MongoDb = "MongoDB";
        public const string DefaultMongoDatabase = "acczite_master";

        public string DbType { get; set; } = string.Empty;
        public string Server { get; set; } = string.Empty;
        public string Port { get; set; } = string.Empty;
        public string Database { get; set; } = string.Empty;
        public string Username { get; set; } = string.Empty;
        public string Password { get; set; } = string.Empty;
        public string MongoUri { get; set; } = string.Empty;

        public bool IsMongo => string.Equals(DbType?.Trim(), MongoDb, StringComparison.OrdinalIgnoreCase);
        public bool IsMySql => string.Equals(DbType?.Trim(), MySql, StringComparison.OrdinalIgnoreCase);
        public bool IsSqlServer => string.Equals(DbType?.Trim(), SqlServer, StringComparison.OrdinalIgnoreCase);

        /// <summary>The provider name the rest of the app compares against ("MySQL", "SQL Server", "MongoDB").</summary>
        public string CanonicalType => IsMongo ? MongoDb : IsMySql ? MySql : IsSqlServer ? SqlServer : (DbType ?? string.Empty).Trim();

        /// <summary>Returns null when the settings can be used, otherwise what is missing.</summary>
        public string? Validate()
        {
            if (IsMongo)
            {
                if (string.IsNullOrWhiteSpace(MongoUri))
                    return "Enter the MongoDB connection URI.";
                try
                {
                    MongoUrl.Create(MongoUri.Trim());
                }
                catch (Exception ex)
                {
                    return $"The MongoDB URI is not valid: {ex.Message}";
                }
                return null;
            }

            if (!IsMySql && !IsSqlServer)
                return $"Database type '{DbType}' is not supported. Choose MySQL, SQL Server or MongoDB.";
            if (string.IsNullOrWhiteSpace(Server))
                return "Enter the server / host.";
            if (string.IsNullOrWhiteSpace(Database))
                return "Enter the database name.";
            if (!string.IsNullOrWhiteSpace(Port) && !ushort.TryParse(Port.Trim(), out _))
                return "Port must be a number between 1 and 65535.";
            return null;
        }

        /// <summary>
        /// Builds the provider connection string with the driver's own builder, so a password
        /// containing ; = or quotes cannot break the string or add extra settings.
        /// </summary>
        public string BuildConnectionString()
        {
            if (IsMongo)
                return MongoUri.Trim();

            if (IsMySql)
            {
                var builder = new MySqlConnectionStringBuilder
                {
                    Server = Server.Trim(),
                    Port = ushort.TryParse(Port?.Trim(), out var port) && port > 0 ? port : 3306u,
                    Database = Database.Trim(),
                    UserID = (Username ?? string.Empty).Trim(),
                    Password = Password ?? string.Empty,
                };
                return builder.ConnectionString;
            }

            if (IsSqlServer)
            {
                var dataSource = Server.Trim();
                if (!string.IsNullOrWhiteSpace(Port) && !dataSource.Contains(','))
                    dataSource += "," + Port.Trim();

                var builder = new SqlConnectionStringBuilder
                {
                    DataSource = dataSource,
                    InitialCatalog = Database.Trim(),
                    TrustServerCertificate = true,
                };

                if (string.IsNullOrWhiteSpace(Username))
                {
                    // No login entered: use the Windows account (typical for a local SQL Server Express).
                    builder.IntegratedSecurity = true;
                }
                else
                {
                    builder.UserID = Username.Trim();
                    builder.Password = Password ?? string.Empty;
                }
                return builder.ConnectionString;
            }

            throw new NotSupportedException($"Database type '{DbType}' is not supported.");
        }

        /// <summary>
        /// The database to use. For MongoDB it is the database in the URI path
        /// (mongodb://host/acczite → "acczite"), or acczite_master when the URI has none.
        /// </summary>
        public string ResolveDatabaseName()
        {
            if (IsMongo)
            {
                try
                {
                    var name = MongoUrl.Create(MongoUri.Trim()).DatabaseName;
                    if (!string.IsNullOrWhiteSpace(name))
                        return name;
                }
                catch
                {
                }
                return DefaultMongoDatabase;
            }

            return (Database ?? string.Empty).Trim();
        }
    }

    /// <summary>
    /// Keeps the user's database settings in %APPDATA%\Acczite\dbconfig.dat, encrypted with
    /// Windows DPAPI for the current user (the same protection as session.dat).
    /// Nothing is kept next to the exe, so a copy of the program never carries a login.
    /// </summary>
    public static class DatabaseSettingsStore
    {
        private static readonly byte[] Entropy = System.Text.Encoding.UTF8.GetBytes("Acczite.DatabaseSettings.v1");

        public static string FolderPath =>
            Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData), "Acczite");

        public static string FilePath => Path.Combine(FolderPath, "dbconfig.dat");

        /// <summary>The saved settings, or null when none are saved (or the file cannot be read).</summary>
        public static DatabaseSettings? Load()
        {
            try
            {
                if (!File.Exists(FilePath))
                    return null;

                var protectedBytes = File.ReadAllBytes(FilePath);
                var json = ProtectedData.Unprotect(protectedBytes, Entropy, DataProtectionScope.CurrentUser);
                return JsonSerializer.Deserialize<DatabaseSettings>(json);
            }
            catch
            {
                return null;
            }
        }

        public static bool HasUsableSettings()
        {
            var settings = Load();
            return settings != null && settings.Validate() == null;
        }

        /// <summary>Writes the settings. Throws if they cannot be written, so the caller can tell the user.</summary>
        public static void Save(DatabaseSettings settings)
        {
            Directory.CreateDirectory(FolderPath);
            var json = JsonSerializer.SerializeToUtf8Bytes(settings);
            var protectedBytes = ProtectedData.Protect(json, Entropy, DataProtectionScope.CurrentUser);

            var tempPath = FilePath + ".tmp";
            File.WriteAllBytes(tempPath, protectedBytes);
            File.Move(tempPath, FilePath, overwrite: true);
        }

        /// <summary>Puts the settings into the running session, so new database work uses them right away.</summary>
        public static void ApplyToSession(DatabaseSettings? settings, SessionManager session)
        {
            if (settings == null || settings.Validate() != null)
            {
                session.SelectedDatabaseType = null;
                session.ConnectionString = null;
                session.DatabaseName = null;
                return;
            }

            session.SelectedDatabaseType = settings.CanonicalType;
            session.ConnectionString = settings.BuildConnectionString();
            session.DatabaseName = settings.ResolveDatabaseName();
        }

        public static void ApplySavedToSession() => ApplyToSession(Load(), SessionManager.Instance);
    }
}
