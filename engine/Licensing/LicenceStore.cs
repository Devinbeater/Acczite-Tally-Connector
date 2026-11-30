using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Acczite.Engine.Licensing;

/// <summary>
/// Keeps the last verified licence statement, the last definite server answer and the latest
/// time seen, in %APPDATA%\Acczite\licence.dat encrypted for the Windows user.
///
/// The file is a convenience for working offline, not proof: a statement read from it is
/// signature-checked again, and an edited or copied file fails that check or the device check.
/// Outside Windows (development only) nothing is written; the cache lasts for the process.
/// </summary>
public sealed class LicenceStore
{
    public sealed class Entry
    {
        public string? Statement { get; set; }
        public ServerLicenceAnswer? Definite { get; set; }
        public DateTimeOffset? LastVerifiedAt { get; set; }
    }

    private sealed class FileShape
    {
        public DateTimeOffset? MaxSeen { get; set; }
        public Dictionary<string, Entry> Organizations { get; set; } = new();
    }

    private static readonly byte[] Entropy = Encoding.UTF8.GetBytes("Acczite.Licence.v1");
    private readonly object _gate = new();
    private readonly string _path;
    private FileShape? _memory;

    public LicenceStore(string folder)
    {
        Folder = folder;
        _path = Path.Combine(folder, "licence.dat");
    }

    public string Folder { get; }

    public (Entry? Entry, DateTimeOffset? MaxSeen) Load(string organizationId)
    {
        lock (_gate)
        {
            var data = Read();
            data.Organizations.TryGetValue(organizationId, out var entry);
            return (entry, data.MaxSeen);
        }
    }

    public void Save(string organizationId, Entry entry, DateTimeOffset? maxSeen)
    {
        lock (_gate)
        {
            var data = Read();
            data.Organizations[organizationId] = entry;
            if (maxSeen.HasValue && (!data.MaxSeen.HasValue || maxSeen > data.MaxSeen)) data.MaxSeen = maxSeen;
            Write(data);
        }
    }

    public void SaveMaxSeen(DateTimeOffset maxSeen)
    {
        lock (_gate)
        {
            var data = Read();
            if (data.MaxSeen.HasValue && data.MaxSeen >= maxSeen) return;
            data.MaxSeen = maxSeen;
            Write(data);
        }
    }

    private FileShape Read()
    {
        if (!OperatingSystem.IsWindows()) return _memory ??= new FileShape();
        try
        {
            if (!File.Exists(_path)) return new FileShape();
            var json = ProtectedData.Unprotect(File.ReadAllBytes(_path), Entropy, DataProtectionScope.CurrentUser);
            return JsonSerializer.Deserialize<FileShape>(json) ?? new FileShape();
        }
        catch (Exception ex) when (ex is CryptographicException or JsonException or IOException)
        {
            // Unreadable (another user, damaged): start again. Nothing in it grants anything by itself.
            return new FileShape();
        }
    }

    private void Write(FileShape data)
    {
        if (!OperatingSystem.IsWindows())
        {
            _memory = data;
            return;
        }
        try
        {
            Directory.CreateDirectory(Path.GetDirectoryName(_path)!);
            var bytes = ProtectedData.Protect(JsonSerializer.SerializeToUtf8Bytes(data), Entropy, DataProtectionScope.CurrentUser);
            var temp = _path + ".tmp";
            File.WriteAllBytes(temp, bytes);
            File.Move(temp, _path, overwrite: true);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or CryptographicException)
        {
            // Not cached this time; the engine simply checks with the server again later.
        }
    }
}
