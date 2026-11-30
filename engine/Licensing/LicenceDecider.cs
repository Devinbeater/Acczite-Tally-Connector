namespace Acczite.Engine.Licensing;

/// <summary>
/// Turns the facts the engine holds into a decision. Pure: no I/O, no clock of its own.
/// The rules are the table in section 3 of docs/LICENSING-CONTRACT.md.
/// </summary>
public static class LicenceDecider
{
    /// <summary>How far the computer's clock may be behind before a statement is treated as unusable.</summary>
    public static readonly TimeSpan ClockTolerance = TimeSpan.FromMinutes(10);

    public static LicenceDecision Decide(LicenceInputs i)
    {
        var d = new LicenceDecision
        {
            EnforcementEnabled = i.EnforcementEnabled,
            LastCheckAt = i.LastCheckAt,
            LastCheckSucceeded = i.LastOutcome == LicenceCheckOutcome.Definite,
            PlanName = i.Statement?.Plan ?? i.Definite?.PlanName,
            ExpiresAt = i.Statement?.LicenceExpiresAt ?? i.Definite?.ExpiresAt,
            LastVerifiedAt = i.Statement is null ? null : i.LastVerifiedAt,
            DeviceLimit = i.Definite?.DeviceLimit,
            DevicesUsed = i.Definite?.DevicesUsed,
            Packages = i.Definite?.Packages ?? new List<LicencePackage>(),
            RenewUrl = i.Definite?.RenewUrl
        };

        if (!i.SignedIn)
            return Block(d, LicenceStatus.Unverified, "Sign in to sync.", reason: null);

        var clockSetBack = i.MaxSeen.HasValue && i.Now < i.MaxSeen.Value - ClockTolerance;
        var usable = !clockSetBack && IsUsable(i.Statement, i);

        // 1. The account was reported expired at sign-in and the server has not said otherwise since.
        if (!i.DefiniteSinceSignIn && i.SignInExpired)
            return Block(d, LicenceStatus.Expired, ExpiredMessage, reason: null);

        // 2. A definite "no" from the server, even if it is not reachable now.
        if (i.Definite is not null && LicenceStatus.BlocksSync(i.Definite.Status))
            return Block(d, i.Definite.Status, MessageFor(i.Definite.Status, i.Definite.Reason), i.Definite.Reason);

        // 3. The last answer could not be trusted: never fall back to an older statement.
        if (i.LastOutcome == LicenceCheckOutcome.Invalid)
            return Unverified(d, i, "The answer from the Acczite server could not be verified.", grace: null);

        // 4. Verified just now.
        if (i.LastOutcome == LicenceCheckOutcome.Definite && i.Definite?.Status == LicenceStatus.Active && usable)
        {
            d.Status = WithinRenewalWindow(i, d.ExpiresAt) ? LicenceStatus.Expiring : LicenceStatus.Active;
            d.SyncAllowed = true;
            Finish(d, i);
            return d;
        }

        // 5. Offline (or not checked yet) with a statement still inside its time limit.
        if (usable)
            return Allowed(d, i, grace: i.Statement!.ExpiresAt);

        string why = clockSetBack
            ? "This computer's clock is behind the last time Acczite saw, so the saved licence cannot be trusted."
            : i.Statement is not null && IsForThisInstallation(i.Statement, i) && i.Now >= i.Statement.ExpiresAt
                ? "The offline period has ended and the licence has not been checked since."
                : "The licence could not be checked with the Acczite server.";
        return Unverified(d, i, why, grace: null);
    }

    public const string ExpiredMessage = "Your licence has expired. Renew it on the Subscription screen to sync again.";

    public static string MessageFor(string status, string? reason) => status switch
    {
        LicenceStatus.Expired => ExpiredMessage,
        LicenceStatus.Revoked => reason ?? "Your licence has been withdrawn. Contact Acczite support.",
        LicenceStatus.None => "This organisation has no Acczite licence yet. Choose a package on the Subscription screen.",
        LicenceStatus.DeviceLimit => reason ?? "Your licence is already in use on the maximum number of computers. Release one on the Subscription screen or contact Acczite support.",
        _ => "The licence could not be verified with the Acczite server. Connect to the internet and try again."
    };

    private static bool IsForThisInstallation(VerifiedStatement s, LicenceInputs i) =>
        string.Equals(s.OrganizationId, i.OrganizationId, StringComparison.Ordinal)
        && string.Equals(s.DeviceId, i.DeviceId, StringComparison.Ordinal);

    private static bool IsUsable(VerifiedStatement? s, LicenceInputs i) =>
        s is not null
        && IsForThisInstallation(s, i)
        && i.Now < s.ExpiresAt
        && i.Now >= s.IssuedAt - ClockTolerance;

    private static bool WithinRenewalWindow(LicenceInputs i, DateTimeOffset? expiresAt) =>
        i.Definite?.RenewalWindowDays is int days && days > 0
        && expiresAt.HasValue
        && expiresAt.Value - i.Now <= TimeSpan.FromDays(days);

    private static LicenceDecision Allowed(LicenceDecision d, LicenceInputs i, DateTimeOffset grace)
    {
        d.Status = LicenceStatus.Unverified;
        d.SyncAllowed = true;
        d.GraceEndsAt = grace;
        d.Reason = "Working offline with the licence verified earlier.";
        Finish(d, i);
        return d;
    }

    // Each "why" is one sentence with no instruction: the UI adds its own follow-on sentence.
    private static LicenceDecision Unverified(LicenceDecision d, LicenceInputs i, string why, DateTimeOffset? grace)
    {
        d.Status = LicenceStatus.Unverified;
        d.GraceEndsAt = grace;
        d.Reason = why;
        d.BlockMessage = $"{why} Syncing is paused until the licence is verified.";
        // Rollout: with enforcement off, an unverifiable licence is logged but does not stop syncing.
        d.SyncAllowed = !i.EnforcementEnabled;
        d.WouldBlock = !i.EnforcementEnabled;
        Finish(d, i);
        return d;
    }

    private static LicenceDecision Block(LicenceDecision d, string status, string message, string? reason)
    {
        d.Status = status;
        d.SyncAllowed = false;
        d.BlockMessage = message;
        d.Reason = reason;
        if (status == LicenceStatus.None)
        {
            d.PlanName = null;
            d.ExpiresAt = null;
        }
        d.GraceEndsAt = null;
        return FinishDays(d, null);
    }

    private static void Finish(LicenceDecision d, LicenceInputs i) => FinishDays(d, i.Now);

    private static LicenceDecision FinishDays(LicenceDecision d, DateTimeOffset? now)
    {
        d.DaysLeft = now.HasValue && d.ExpiresAt.HasValue
            ? (int)Math.Floor((d.ExpiresAt.Value - now.Value).TotalDays)
            : null;
        return d;
    }
}
