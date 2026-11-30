using System.Security.Cryptography;
using System.Text;
using Acczite.Engine.Licensing;
using Xunit;

namespace Acczite.Engine.Tests;

public class LicenceStatementVerifierTests
{
    [Fact]
    public void Accepts_a_correctly_signed_statement_and_reads_its_claims()
    {
        using var s = new TestSigner();
        var iat = DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
        var r = LicenceStatementVerifier.Verify(s.Sign(TestSigner.Payload(iat: iat, grace: TimeSpan.FromHours(24))), s.Trusted);

        Assert.True(r.Ok, r.Error);
        Assert.Equal("org1", r.Statement!.OrganizationId);
        Assert.Equal("dev1", r.Statement.DeviceId);
        Assert.Equal("Annual", r.Statement.Plan);
        Assert.Equal(iat, r.Statement.IssuedAt);
        Assert.Equal(iat.AddHours(24), r.Statement.ExpiresAt);
    }

    [Fact]
    public void Accepts_an_audience_list_that_includes_the_connector()
    {
        using var s = new TestSigner();
        var r = LicenceStatementVerifier.Verify(s.Sign(TestSigner.Payload(aud: new[] { "other", LicenceStatementVerifier.Audience })), s.Trusted);
        Assert.True(r.Ok, r.Error);
    }

    [Fact]
    public void Refuses_a_statement_signed_by_an_untrusted_key()
    {
        using var server = new TestSigner();
        using var forger = new TestSigner(); // same key id, different key
        var r = LicenceStatementVerifier.Verify(forger.Sign(TestSigner.Payload()), server.Trusted);
        Assert.False(r.Ok);
    }

    [Fact]
    public void Refuses_a_statement_whose_contents_were_edited()
    {
        using var s = new TestSigner();
        var parts = s.Sign(TestSigner.Payload(sub: "org1")).Split('.');
        var edited = TestSigner.B64(Encoding.UTF8.GetBytes(Encoding.UTF8.GetString(LicenceStatementVerifier.Base64Url(parts[1])).Replace("org1", "org2")));
        var r = LicenceStatementVerifier.Verify(parts[0] + "." + edited + "." + parts[2], s.Trusted);
        Assert.False(r.Ok);
    }

    [Theory]
    [InlineData("none")]
    [InlineData("HS256")]
    [InlineData("RS256")]
    [InlineData("ES384")]
    public void Refuses_any_signature_type_other_than_ES256(string alg)
    {
        using var s = new TestSigner();
        var r = LicenceStatementVerifier.Verify(s.Sign(TestSigner.Payload(), alg: alg), s.Trusted);
        Assert.False(r.Ok);
    }

    [Fact]
    public void Refuses_an_unsigned_statement()
    {
        using var s = new TestSigner();
        var parts = s.Sign(TestSigner.Payload()).Split('.');
        Assert.False(LicenceStatementVerifier.Verify(parts[0] + "." + parts[1] + ".", s.Trusted).Ok);
    }

    [Fact]
    public void Refuses_an_unknown_key_id()
    {
        using var s = new TestSigner();
        Assert.False(LicenceStatementVerifier.Verify(s.Sign(TestSigner.Payload(), kid: "elsewhere"), s.Trusted).Ok);
    }

    [Fact]
    public void Refuses_the_wrong_issuer_or_audience()
    {
        using var s = new TestSigner();
        Assert.False(LicenceStatementVerifier.Verify(s.Sign(TestSigner.Payload(iss: "someone-else")), s.Trusted).Ok);
        Assert.False(LicenceStatementVerifier.Verify(s.Sign(TestSigner.Payload(aud: "another-product")), s.Trusted).Ok);
    }

    [Fact]
    public void Refuses_an_offline_limit_that_outlasts_the_licence()
    {
        using var s = new TestSigner();
        var payload = (Dictionary<string, object?>)TestSigner.Payload();
        payload["exp"] = (long)payload["lic_exp"]! + 3600;
        Assert.False(LicenceStatementVerifier.Verify(s.Sign(payload), s.Trusted).Ok);
    }

    [Fact]
    public void Refuses_missing_claims()
    {
        using var s = new TestSigner();
        var payload = (Dictionary<string, object?>)TestSigner.Payload();
        payload.Remove("dev");
        Assert.False(LicenceStatementVerifier.Verify(s.Sign(payload), s.Trusted).Ok);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("not-a-jws")]
    [InlineData("a.b.c")]
    [InlineData("!!!.###.$$$")]
    public void Refuses_garbage(string? jws)
    {
        using var s = new TestSigner();
        Assert.False(LicenceStatementVerifier.Verify(jws, s.Trusted).Ok);
    }

    [Fact]
    public void Refuses_a_DER_encoded_signature()
    {
        using var s = new TestSigner();
        var parts = s.Sign(TestSigner.Payload()).Split('.');
        var der = s.Key.SignData(Encoding.ASCII.GetBytes(parts[0] + "." + parts[1]), HashAlgorithmName.SHA256, DSASignatureFormat.Rfc3279DerSequence);
        Assert.False(LicenceStatementVerifier.Verify(parts[0] + "." + parts[1] + "." + TestSigner.B64(der), s.Trusted).Ok);
    }
}
