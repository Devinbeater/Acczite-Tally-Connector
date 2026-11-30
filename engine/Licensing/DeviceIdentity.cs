using System.Security.Cryptography;
using System.Text;

namespace Acczite.Engine.Licensing;

/// <summary>
/// A stable identifier for this installation, used to count devices against a licence.
///
/// id = base64url(SHA-256(random ‖ MachineGuid ‖ Windows user SID))
/// - The random part is stored encrypted for the Windows user (DPAPI), so a copied settings
///   folder does not carry the identity to another user or computer.
/// - MachineGuid separates computers; the user SID separates users on a shared hosted server.
/// - Reinstalling Windows changes MachineGuid and so gives a new device id.
/// It is an identifier, not a secret: the licence statement it appears in is what is protected.
/// </summary>
public static class DeviceIdentity
{
    private static readonly byte[] Entropy = Encoding.UTF8.GetBytes("Acczite.DeviceIdentity.v1");

    public static string Compute(string folder)
    {
        var random = LoadOrCreateRandom(folder);
        var machine = MachineGuid() ?? "unknown-machine";
        var user = UserSid() ?? Environment.UserName;

        var material = new List<byte>(random);
        material.Add(0);
        material.AddRange(Encoding.UTF8.GetBytes(machine));
        material.Add(0);
        material.AddRange(Encoding.UTF8.GetBytes(user));

        var hash = SHA256.HashData(material.ToArray());
        return Convert.ToBase64String(hash).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private static byte[] LoadOrCreateRandom(string folder)
    {
        var path = Path.Combine(folder, "device.dat");
        try
        {
            if (File.Exists(path))
            {
                var stored = File.ReadAllBytes(path);
                var value = OperatingSystem.IsWindows()
                    ? ProtectedData.Unprotect(stored, Entropy, DataProtectionScope.CurrentUser)
                    : stored;
                if (value.Length == 16) return value;
            }
        }
        catch (CryptographicException)
        {
            // Encrypted for another user or computer: this is a new installation.
        }
        catch (IOException) { }

        var fresh = RandomNumberGenerator.GetBytes(16);
        try
        {
            Directory.CreateDirectory(folder);
            // Outside Windows (development only) there is no DPAPI; the value is stored as is.
            var toStore = OperatingSystem.IsWindows()
                ? ProtectedData.Protect(fresh, Entropy, DataProtectionScope.CurrentUser)
                : fresh;
            File.WriteAllBytes(path, toStore);
        }
        catch (IOException) { }
        catch (UnauthorizedAccessException) { }
        return fresh;
    }

    private static string? MachineGuid()
    {
        if (!OperatingSystem.IsWindows()) return null;
        try
        {
            using var hklm = Microsoft.Win32.RegistryKey.OpenBaseKey(Microsoft.Win32.RegistryHive.LocalMachine, Microsoft.Win32.RegistryView.Registry64);
            using var key = hklm.OpenSubKey(@"SOFTWARE\Microsoft\Cryptography");
            return key?.GetValue("MachineGuid") as string;
        }
        catch
        {
            return null;
        }
    }

    private static string? UserSid()
    {
        if (!OperatingSystem.IsWindows()) return null;
        try
        {
            using var identity = System.Security.Principal.WindowsIdentity.GetCurrent();
            return identity.User?.Value;
        }
        catch
        {
            return null;
        }
    }
}
