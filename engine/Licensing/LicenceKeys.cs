using System.Security.Cryptography;

namespace Acczite.Engine.Licensing;

/// <summary>
/// The public keys whose signatures the engine accepts on licence statements.
///
/// Keys are built into the program on purpose: a key read from a settings file or the
/// environment could be replaced by the customer, who could then sign their own licence.
/// The matching private keys exist only on the Acczite server.
/// </summary>
public static class LicenceKeys
{
    /// <summary>
    /// (key id, PEM public key). Empty until the server's production key pair is created.
    /// To rotate: add the new key here and ship it, then start signing with it on the server,
    /// then remove the old one in a later release.
    /// </summary>
    private static readonly (string KeyId, string Pem)[] BuiltIn = Array.Empty<(string, string)>();

    public static IReadOnlyDictionary<string, ECDsa> Load(Action<string>? log = null)
    {
        var keys = new Dictionary<string, ECDsa>(StringComparer.Ordinal);
        foreach (var (kid, pem) in BuiltIn) Add(keys, kid, pem, log);

#if DEBUG
        // Development builds only: trust a test key so the checks can be exercised without the real server.
        // Release builds ignore these variables entirely.
        var file = Environment.GetEnvironmentVariable("LICENSE_TEST_PUBLIC_KEY_FILE");
        if (!string.IsNullOrWhiteSpace(file) && File.Exists(file))
        {
            var kid = Environment.GetEnvironmentVariable("LICENSE_TEST_KEY_ID");
            Add(keys, string.IsNullOrWhiteSpace(kid) ? "test" : kid, File.ReadAllText(file), log);
            log?.Invoke("Development build: trusting a test licence key.");
        }
#endif
        return keys;
    }

    private static void Add(Dictionary<string, ECDsa> keys, string kid, string pem, Action<string>? log)
    {
        try
        {
            var key = ECDsa.Create();
            key.ImportFromPem(pem);
            if (key.KeySize != 256)
            {
                log?.Invoke($"Licence key '{kid}' ignored: it is not a P-256 key.");
                key.Dispose();
                return;
            }
            keys[kid] = key;
        }
        catch (Exception ex) when (ex is ArgumentException or CryptographicException)
        {
            log?.Invoke($"Licence key '{kid}' ignored: {ex.Message}");
        }
    }
}

/// <summary>
/// Whether an unverifiable licence stops syncing. Fixed when the engine is built, so it cannot be
/// switched off on a customer's computer: build with -p:LicenseEnforcementEnabled=true to turn it on.
/// Development builds may also turn it on with the environment variable LICENSE_ENFORCEMENT_ENABLED=true.
/// </summary>
public static class LicenceEnforcement
{
    public static bool Enabled { get; } = Compute();

    private static bool Compute()
    {
#if LICENSE_ENFORCEMENT
        return true;
#elif DEBUG
        var v = Environment.GetEnvironmentVariable("LICENSE_ENFORCEMENT_ENABLED");
        return string.Equals(v, "true", StringComparison.OrdinalIgnoreCase) || v == "1";
#else
        return false;
#endif
    }
}
