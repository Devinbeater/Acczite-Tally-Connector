using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Acczite.Engine.Licensing;

namespace Acczite.Engine.Tests;

/// <summary>Signs licence statements the way the Acczite server will, with throwaway keys.</summary>
internal sealed class TestSigner : IDisposable
{
    public ECDsa Key { get; } = ECDsa.Create(ECCurve.NamedCurves.nistP256);
    public string KeyId { get; }

    public TestSigner(string keyId = "test") => KeyId = keyId;

    public IReadOnlyDictionary<string, ECDsa> Trusted => new Dictionary<string, ECDsa> { [KeyId] = Key };

    public string Sign(object payload, string alg = "ES256", string? kid = null)
    {
        var header = B64(JsonSerializer.SerializeToUtf8Bytes(new { alg, typ = "JWT", kid = kid ?? KeyId }));
        var body = B64(JsonSerializer.SerializeToUtf8Bytes(payload));
        var signature = Key.SignData(Encoding.ASCII.GetBytes(header + "." + body), HashAlgorithmName.SHA256, DSASignatureFormat.IeeeP1363FixedFieldConcatenation);
        return header + "." + body + "." + B64(signature);
    }

    public static object Payload(
        string sub = "org1", string dev = "dev1", DateTimeOffset? iat = null, TimeSpan? grace = null, TimeSpan? licence = null,
        string iss = LicenceStatementVerifier.Issuer, object? aud = null, string? plan = "Annual")
    {
        var issued = iat ?? DateTimeOffset.UtcNow;
        var licExp = issued + (licence ?? TimeSpan.FromDays(100));
        var exp = issued + (grace ?? TimeSpan.FromHours(24));
        if (exp > licExp) exp = licExp;
        return new Dictionary<string, object?>
        {
            ["iss"] = iss,
            ["aud"] = aud ?? LicenceStatementVerifier.Audience,
            ["sub"] = sub,
            ["dev"] = dev,
            ["plan"] = plan,
            ["iat"] = issued.ToUnixTimeSeconds(),
            ["exp"] = exp.ToUnixTimeSeconds(),
            ["lic_exp"] = licExp.ToUnixTimeSeconds(),
            ["jti"] = Guid.NewGuid().ToString()
        };
    }

    public static string B64(byte[] bytes) => Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    public void Dispose() => Key.Dispose();
}
