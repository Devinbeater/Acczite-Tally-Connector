using Acczite.Engine.Licensing;
using Xunit;

namespace Acczite.Engine.Tests;

/// <summary>The decision table in section 3 of docs/LICENSING-CONTRACT.md, case by case.</summary>
public class LicenceDeciderTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 1, 10, 0, 0, TimeSpan.Zero);

    private static VerifiedStatement Statement(string org = "org1", string dev = "dev1", TimeSpan? issuedAgo = null, TimeSpan? grace = null, TimeSpan? licenceLeft = null)
    {
        var iat = Now - (issuedAgo ?? TimeSpan.FromMinutes(5));
        var licExp = Now + (licenceLeft ?? TimeSpan.FromDays(100));
        var exp = iat + (grace ?? TimeSpan.FromHours(24));
        if (exp > licExp) exp = licExp;
        return new VerifiedStatement("raw", org, dev, "Annual", licExp, iat, exp, "jti");
    }

    private static ServerLicenceAnswer Answer(string status, int? window = null, string? reason = null) =>
        new() { Status = status, PlanName = "Annual", ExpiresAt = Now.AddDays(100), RenewalWindowDays = window, Reason = reason, ReceivedAt = Now };

    private static LicenceInputs Inputs(
        bool enforce = true,
        LicenceCheckOutcome outcome = LicenceCheckOutcome.Definite,
        ServerLicenceAnswer? definite = null,
        VerifiedStatement? statement = null,
        bool signedIn = true,
        bool definiteSinceSignIn = true,
        bool signInExpired = false,
        DateTimeOffset? maxSeen = null,
        DateTimeOffset? now = null) => new()
    {
        SignedIn = signedIn,
        EnforcementEnabled = enforce,
        Now = now ?? Now,
        MaxSeen = maxSeen,
        OrganizationId = "org1",
        DeviceId = "dev1",
        LastOutcome = outcome,
        LastCheckAt = Now,
        LastVerifiedAt = Now.AddMinutes(-5),
        Definite = definite,
        Statement = statement,
        DefiniteSinceSignIn = definiteSinceSignIn,
        SignInExpired = signInExpired
    };

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Verified_active_licence_allows_sync(bool enforce)
    {
        var d = LicenceDecider.Decide(Inputs(enforce, definite: Answer(LicenceStatus.Active), statement: Statement()));
        Assert.Equal(LicenceStatus.Active, d.Status);
        Assert.True(d.SyncAllowed);
        Assert.False(d.WouldBlock);
        Assert.True(d.LastCheckSucceeded);
        Assert.Null(d.GraceEndsAt);
        Assert.Equal(100, d.DaysLeft);
    }

    [Fact]
    public void Active_licence_inside_the_renewal_window_is_expiring_and_still_allowed()
    {
        var d = LicenceDecider.Decide(Inputs(definite: Answer(LicenceStatus.Active, window: 15), statement: Statement(licenceLeft: TimeSpan.FromDays(10))));
        Assert.Equal(LicenceStatus.Expiring, d.Status);
        Assert.True(d.SyncAllowed);
        Assert.Equal(10, d.DaysLeft);
    }

    [Fact]
    public void Without_a_renewal_window_there_is_no_expiring_state()
    {
        var d = LicenceDecider.Decide(Inputs(definite: Answer(LicenceStatus.Active, window: null), statement: Statement(licenceLeft: TimeSpan.FromDays(2))));
        Assert.Equal(LicenceStatus.Active, d.Status);
    }

    [Theory]
    [InlineData(LicenceStatus.Expired, true)]
    [InlineData(LicenceStatus.Expired, false)]
    [InlineData(LicenceStatus.Revoked, true)]
    [InlineData(LicenceStatus.Revoked, false)]
    [InlineData(LicenceStatus.None, true)]
    [InlineData(LicenceStatus.None, false)]
    [InlineData(LicenceStatus.DeviceLimit, true)]
    [InlineData(LicenceStatus.DeviceLimit, false)]
    public void A_definite_no_from_the_server_blocks_whatever_the_rollout_setting(string status, bool enforce)
    {
        var d = LicenceDecider.Decide(Inputs(enforce, definite: Answer(status, reason: "Because.")));
        Assert.Equal(status, d.Status);
        Assert.False(d.SyncAllowed);
        Assert.False(string.IsNullOrWhiteSpace(d.BlockMessage));
    }

    [Fact]
    public void A_definite_no_still_blocks_when_the_server_is_unreachable_later()
    {
        var d = LicenceDecider.Decide(Inputs(outcome: LicenceCheckOutcome.Unreachable, definite: Answer(LicenceStatus.Expired)));
        Assert.Equal(LicenceStatus.Expired, d.Status);
        Assert.False(d.SyncAllowed);
    }

    [Fact]
    public void Revoked_and_device_limit_carry_the_server_reason()
    {
        Assert.Equal("Refund issued.", LicenceDecider.Decide(Inputs(definite: Answer(LicenceStatus.Revoked, reason: "Refund issued."))).Reason);
        Assert.Equal("Two PCs max.", LicenceDecider.Decide(Inputs(definite: Answer(LicenceStatus.DeviceLimit, reason: "Two PCs max."))).BlockMessage);
    }

    [Fact]
    public void None_has_no_plan_expiry_or_days()
    {
        var d = LicenceDecider.Decide(Inputs(definite: Answer(LicenceStatus.None)));
        Assert.Null(d.PlanName);
        Assert.Null(d.ExpiresAt);
        Assert.Null(d.DaysLeft);
    }

    [Fact]
    public void Server_unreachable_with_a_cached_statement_allows_sync_until_the_offline_limit()
    {
        var statement = Statement(issuedAgo: TimeSpan.FromHours(3), grace: TimeSpan.FromHours(24));
        var d = LicenceDecider.Decide(Inputs(outcome: LicenceCheckOutcome.Unreachable, definite: Answer(LicenceStatus.Active), statement: statement));
        Assert.Equal(LicenceStatus.Unverified, d.Status);
        Assert.True(d.SyncAllowed);
        Assert.False(d.WouldBlock);
        Assert.Equal(statement.ExpiresAt, d.GraceEndsAt);
        Assert.False(d.LastCheckSucceeded);
    }

    [Fact]
    public void Server_unreachable_after_the_offline_limit_blocks_when_enforced()
    {
        var statement = Statement(issuedAgo: TimeSpan.FromHours(25), grace: TimeSpan.FromHours(24));
        var d = LicenceDecider.Decide(Inputs(outcome: LicenceCheckOutcome.Unreachable, definite: Answer(LicenceStatus.Active), statement: statement));
        Assert.Equal(LicenceStatus.Unverified, d.Status);
        Assert.False(d.SyncAllowed);
        Assert.Null(d.GraceEndsAt);
        Assert.Contains("offline period has ended", d.Reason);
    }

    [Fact]
    public void Server_unreachable_with_no_cache_blocks_when_enforced()
    {
        var d = LicenceDecider.Decide(Inputs(outcome: LicenceCheckOutcome.Unreachable));
        Assert.Equal(LicenceStatus.Unverified, d.Status);
        Assert.False(d.SyncAllowed);
        Assert.Null(d.LastVerifiedAt);
        Assert.Null(d.GraceEndsAt);
    }

    [Fact]
    public void Rollout_server_unreachable_with_no_cache_allows_sync_but_flags_it()
    {
        var d = LicenceDecider.Decide(Inputs(enforce: false, outcome: LicenceCheckOutcome.Unreachable));
        Assert.Equal(LicenceStatus.Unverified, d.Status);
        Assert.True(d.SyncAllowed);
        Assert.True(d.WouldBlock);
    }

    [Fact]
    public void Before_the_first_check_a_cached_statement_is_used_offline()
    {
        var d = LicenceDecider.Decide(Inputs(outcome: LicenceCheckOutcome.NotYet, definiteSinceSignIn: false, definite: Answer(LicenceStatus.Active), statement: Statement()));
        Assert.Equal(LicenceStatus.Unverified, d.Status);
        Assert.True(d.SyncAllowed);
    }

    [Fact]
    public void An_untrustworthy_answer_blocks_even_with_a_good_cached_statement()
    {
        var d = LicenceDecider.Decide(Inputs(outcome: LicenceCheckOutcome.Invalid, definite: Answer(LicenceStatus.Active), statement: Statement()));
        Assert.Equal(LicenceStatus.Unverified, d.Status);
        Assert.False(d.SyncAllowed);
    }

    [Fact]
    public void Rollout_untrustworthy_answer_allows_sync_but_flags_it()
    {
        var d = LicenceDecider.Decide(Inputs(enforce: false, outcome: LicenceCheckOutcome.Invalid));
        Assert.True(d.SyncAllowed);
        Assert.True(d.WouldBlock);
    }

    [Theory]
    [InlineData("org2", "dev1")]
    [InlineData("org1", "dev2")]
    public void A_statement_for_another_organisation_or_computer_is_not_used(string org, string dev)
    {
        var d = LicenceDecider.Decide(Inputs(outcome: LicenceCheckOutcome.Unreachable, definite: Answer(LicenceStatus.Active), statement: Statement(org, dev)));
        Assert.False(d.SyncAllowed);
    }

    [Fact]
    public void Setting_the_clock_back_makes_the_cached_statement_unusable()
    {
        // The statement was issued 30 hours "ago"; the clock was then set back 20 hours to stay inside 24.
        var issued = Now - TimeSpan.FromHours(10);
        var statement = new VerifiedStatement("raw", "org1", "dev1", "Annual", Now.AddDays(100), issued, issued.AddHours(24), "jti");
        var d = LicenceDecider.Decide(Inputs(outcome: LicenceCheckOutcome.Unreachable, definite: Answer(LicenceStatus.Active), statement: statement, maxSeen: Now + TimeSpan.FromHours(20)));
        Assert.False(d.SyncAllowed);
        Assert.Contains("clock", d.Reason);
    }

    [Fact]
    public void A_small_clock_difference_is_tolerated()
    {
        var d = LicenceDecider.Decide(Inputs(definite: Answer(LicenceStatus.Active), statement: Statement(), maxSeen: Now + TimeSpan.FromMinutes(5)));
        Assert.True(d.SyncAllowed);
    }

    [Fact]
    public void A_statement_issued_in_the_future_is_not_used()
    {
        var statement = Statement(issuedAgo: -TimeSpan.FromHours(2));
        var d = LicenceDecider.Decide(Inputs(definite: Answer(LicenceStatus.Active), statement: statement));
        Assert.False(d.SyncAllowed);
    }

    [Fact]
    public void Expired_at_sign_in_blocks_until_the_server_says_otherwise()
    {
        var before = LicenceDecider.Decide(Inputs(enforce: false, outcome: LicenceCheckOutcome.NotYet, definiteSinceSignIn: false, signInExpired: true,
            definite: Answer(LicenceStatus.Active), statement: Statement()));
        Assert.Equal(LicenceStatus.Expired, before.Status);
        Assert.False(before.SyncAllowed);

        var after = LicenceDecider.Decide(Inputs(enforce: false, definiteSinceSignIn: true, signInExpired: true,
            definite: Answer(LicenceStatus.Active), statement: Statement()));
        Assert.Equal(LicenceStatus.Active, after.Status);
        Assert.True(after.SyncAllowed);
    }

    [Fact]
    public void Not_signed_in_never_allows_sync()
    {
        var d = LicenceDecider.Decide(Inputs(enforce: false, signedIn: false, definite: Answer(LicenceStatus.Active), statement: Statement()));
        Assert.False(d.SyncAllowed);
    }

    [Fact]
    public void Active_without_a_usable_statement_is_not_trusted()
    {
        var d = LicenceDecider.Decide(Inputs(definite: Answer(LicenceStatus.Active), statement: null));
        Assert.Equal(LicenceStatus.Unverified, d.Status);
        Assert.False(d.SyncAllowed);
    }
}
