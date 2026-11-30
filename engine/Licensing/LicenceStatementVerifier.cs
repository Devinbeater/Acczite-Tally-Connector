using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace Acczite.Engine.Licensing;

/// <summary>
/// Checks a licence statement: a compact JWS signed with ES256 by the Acczite server.
/// Only keys built into the engine are trusted (see <see cref="LicenceKeys"/>), so a statement
/// cannot be produced on the customer's computer.
/// </summary>
public static class LicenceStatementVerifier
{
    public const string Issuer = "acczite-licensing";
    public const string Audience = "acczite-tally-connector";

    public sealed record Result(VerifiedStatement? Statement, string? Error)
    {
        public bool Ok => Statement is not null;
    }

    public static Result Verify(string? jws, IReadOnlyDictionary<string, ECDsa> trustedKeys)
    {
        if (string.IsNullOrWhiteSpace(jws)) return Fail("No licence statement was supplied.");

        var parts = jws.Split('.');
        if (parts.Length != 3) return Fail("The licence statement is not in the expected format.");

        byte[] headerBytes, payloadBytes, signature;
        try
        {
            headerBytes = Base64Url(parts[0]);
            payloadBytes = Base64Url(parts[1]);
            signature = Base64Url(parts[2]);
        }
        catch (FormatException)
        {
            return Fail("The licence statement is not correctly encoded.");
        }

        try
        {
            using var header = JsonDocument.Parse(headerBytes);
            var h = header.RootElement;
            // Only ES256 is accepted; "none", HMAC and RSA variants are refused outright.
            if (Str(h, "alg") != "ES256") return Fail("The licence statement uses an unsupported signature type.");
            var kid = Str(h, "kid");
            if (kid is null || !trustedKeys.TryGetValue(kid, out var key)) return Fail("The licence statement was signed with an unknown key.");

            // ES256 signatures are the 64-byte r||s form.
            if (signature.Length != 64) return Fail("The licence statement signature is malformed.");
            var signingInput = Encoding.ASCII.GetBytes(parts[0] + "." + parts[1]);
            if (!key.VerifyData(signingInput, signature, HashAlgorithmName.SHA256, DSASignatureFormat.IeeeP1363FixedFieldConcatenation))
                return Fail("The licence statement signature is not valid.");

            using var payload = JsonDocument.Parse(payloadBytes);
            var p = payload.RootElement;
            if (Str(p, "iss") != Issuer) return Fail("The licence statement has the wrong issuer.");
            if (!HasAudience(p)) return Fail("The licence statement is for a different product.");

            var sub = Str(p, "sub");
            var dev = Str(p, "dev");
            var jti = Str(p, "jti");
            var iat = Seconds(p, "iat");
            var exp = Seconds(p, "exp");
            var licExp = Seconds(p, "lic_exp");
            if (string.IsNullOrWhiteSpace(sub) || string.IsNullOrWhiteSpace(dev) || string.IsNullOrWhiteSpace(jti)
                || iat is null || exp is null || licExp is null)
                return Fail("The licence statement is missing required details.");
            if (exp <= iat) return Fail("The licence statement's time limit is not valid.");
            // The offline limit may never outlast the licence itself.
            if (exp > licExp) return Fail("The licence statement outlasts the licence.");

            return new Result(new VerifiedStatement(
                jws, sub, dev, Str(p, "plan"),
                DateTimeOffset.FromUnixTimeSeconds(licExp.Value),
                DateTimeOffset.FromUnixTimeSeconds(iat.Value),
                DateTimeOffset.FromUnixTimeSeconds(exp.Value),
                jti), null);
        }
        catch (JsonException)
        {
            return Fail("The licence statement contents are not readable.");
        }
    }

    private static Result Fail(string error) => new(null, error);

    private static bool HasAudience(JsonElement p)
    {
        if (!p.TryGetProperty("aud", out var aud)) return false;
        if (aud.ValueKind == JsonValueKind.String) return aud.GetString() == Audience;
        if (aud.ValueKind == JsonValueKind.Array)
            return aud.EnumerateArray().Any(a => a.ValueKind == JsonValueKind.String && a.GetString() == Audience);
        return false;
    }

    private static string? Str(JsonElement e, string name) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    private static long? Seconds(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out var n) ? n : null;

    public static byte[] Base64Url(string s)
    {
        var t = s.Replace('-', '+').Replace('_', '/');
        switch (t.Length % 4)
        {
            case 2: t += "=="; break;
            case 3: t += "="; break;
            case 1: throw new FormatException();
        }
        return Convert.FromBase64String(t);
    }
}
