using System.Text.Json;
using Acczite20.Services;

namespace Acczite.Engine;

public sealed class TallyConfig
{
    public string Host { get; set; } = "127.0.0.1";
    public int XmlPort { get; set; } = 9000;
    public int OdbcPort { get; set; } = 9000;

    /// <summary>
    /// Where the customer's Tally runs. It only selects the guidance shown in Settings;
    /// the engine always connects to Host:XmlPort.
    /// </summary>
    public string HostingType { get; set; } = HostingTypes.Local;
}

public static class HostingTypes
{
    public const string Local = "local";
    public const string TallyOnAws = "tally-aws";
    public const string CloudAccess = "tpca";
    public const string ThirdParty = "third-party";

    public static readonly string[] All = { Local, TallyOnAws, CloudAccess, ThirdParty };

    public static string Normalize(string? value) =>
        All.FirstOrDefault(t => string.Equals(t, value?.Trim(), StringComparison.OrdinalIgnoreCase)) ?? Local;
}

/// <summary>
/// Machine configuration for the engine.
/// Database settings are owned by the shared <see cref="DatabaseSettingsStore"/> (encrypted, per user);
/// Tally connection settings live in tallyconfig.json in the engine's data directory.
/// Both are mirrored into the shared SessionManager.
/// </summary>
public sealed class ConfigStore
{
    private const string TallyFile = "tallyconfig.json";
    private readonly object _gate = new();

    // Used only where the OS cannot encrypt the settings file (non-Windows development machines).
    private DatabaseSettings? _unsavedDb;

    public bool HasTallyConfig => File.Exists(TallyFile);

    public DatabaseSettings? LoadDb() => DatabaseSettingsStore.Load() ?? _unsavedDb;

    public bool HasDbConfig
    {
        get
        {
            var settings = LoadDb();
            return settings is not null && settings.Validate() is null;
        }
    }

    /// <summary>Saves and applies the settings. Returns false when they could only be kept for this run.</summary>
    public bool SaveDb(DatabaseSettings settings)
    {
        bool persisted;
        try
        {
            DatabaseSettingsStore.Save(settings);
            _unsavedDb = null;
            persisted = true;
        }
        catch (PlatformNotSupportedException)
        {
            _unsavedDb = settings;
            persisted = false;
        }

        DatabaseSettingsStore.ApplyToSession(settings, SessionManager.Instance);
        return persisted;
    }

    public TallyConfig LoadTally()
    {
        lock (_gate)
        {
            var cfg = new TallyConfig();
            try
            {
                if (!File.Exists(TallyFile)) return cfg;
                using var doc = JsonDocument.Parse(File.ReadAllText(TallyFile));
                if (doc.RootElement.ValueKind != JsonValueKind.Object) return cfg;
                foreach (var p in doc.RootElement.EnumerateObject())
                {
                    var value = p.Value.ValueKind == JsonValueKind.String ? p.Value.GetString() ?? "" : p.Value.ToString();
                    if (p.NameEquals("Host") && !string.IsNullOrWhiteSpace(value)) cfg.Host = value.Trim();
                    else if (p.NameEquals("XmlPort") && int.TryParse(value, out var x)) cfg.XmlPort = x;
                    else if (p.NameEquals("OdbcPort") && int.TryParse(value, out var o)) cfg.OdbcPort = o;
                    else if (p.NameEquals("HostingType")) cfg.HostingType = HostingTypes.Normalize(value);
                }
            }
            catch
            {
                // A damaged file falls back to defaults rather than stopping the engine.
            }
            return cfg;
        }
    }

    public void SaveTally(TallyConfig cfg)
    {
        lock (_gate)
        {
            // Same string-valued format the WPF app writes, plus Host.
            var map = new Dictionary<string, string>
            {
                ["Host"] = string.IsNullOrWhiteSpace(cfg.Host) ? "127.0.0.1" : cfg.Host.Trim(),
                ["XmlPort"] = cfg.XmlPort.ToString(),
                ["OdbcPort"] = cfg.OdbcPort.ToString(),
                ["HostingType"] = HostingTypes.Normalize(cfg.HostingType)
            };
            File.WriteAllText(TallyFile, JsonSerializer.Serialize(map));
        }
        ApplyTallyToSession();
    }

    public void ApplyAllToSession()
    {
        DatabaseSettingsStore.ApplyToSession(LoadDb(), SessionManager.Instance);
        ApplyTallyToSession();
    }

    public void ApplyTallyToSession()
    {
        var cfg = LoadTally();
        var session = SessionManager.Instance;
        session.TallyHost = cfg.Host;
        session.TallyXmlPort = cfg.XmlPort;
        session.TallyOdbcPort = cfg.OdbcPort;
    }
}
