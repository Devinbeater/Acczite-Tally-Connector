using System.Text.Json.Serialization;

namespace Acczite.Engine.Licensing;

// Shapes used by the licence check. This file and the other "pure" licence files
// (LicenceDecider, LicenceStatementVerifier) use only the base class library so the
// unit tests can compile them on their own. See docs/LICENSING-CONTRACT.md.

public static class LicenceStatus
{
    public const string Active = "active";
    public const string Expiring = "expiring";
    public const string Expired = "expired";
    public const string Revoked = "revoked";
    public const string None = "none";
    public const string DeviceLimit = "device_limit";
    public const string Unverified = "unverified";

    /// <summary>The statuses the Acczite server may send.</summary>
    public static readonly string[] FromServer = { Active, Expired, Revoked, None, DeviceLimit };

    /// <summary>A definite answer from the server that stops syncing whatever the rollout setting.</summary>
    public static bool BlocksSync(string status) => status is Expired or Revoked or None or DeviceLimit;
}

public enum LicenceCheckOutcome
{
    /// <summary>No server check has finished since sign-in.</summary>
    NotYet,
    /// <summary>The server answered and the answer was well formed and correctly signed.</summary>
    Definite,
    /// <summary>The server could not be reached, timed out or returned an error status.</summary>
    Unreachable,
    /// <summary>The server answered, but the answer was malformed or its signature or claims were wrong.</summary>
    Invalid
}

public sealed class LicencePackage
{
    public string Code { get; set; } = "";
    public string Name { get; set; } = "";
    public string? Description { get; set; }
    public decimal? Price { get; set; }
    public string Currency { get; set; } = "INR";
    public int DurationMonths { get; set; }
    public int? DeviceLimit { get; set; }
    public List<string> Features { get; set; } = new();
    public string? PayUrl { get; set; }
}

/// <summary>
/// The server's last definite answer. Everything here except <see cref="Status"/> is for display only;
/// permission to sync comes from the signed statement, never from these fields.
/// </summary>
public sealed class ServerLicenceAnswer
{
    public string Status { get; set; } = LicenceStatus.None;
    public string? PlanName { get; set; }
    public DateTimeOffset? ExpiresAt { get; set; }
    public string? Reason { get; set; }
    public int? DeviceLimit { get; set; }
    public int? DevicesUsed { get; set; }
    public int? RenewalWindowDays { get; set; }
    public List<LicencePackage> Packages { get; set; } = new();
    public string? RenewUrl { get; set; }
    public DateTimeOffset ReceivedAt { get; set; }
}

/// <summary>A licence statement whose signature and claims have been checked.</summary>
public sealed record VerifiedStatement(
    string Raw,
    string OrganizationId,
    string DeviceId,
    string? Plan,
    DateTimeOffset LicenceExpiresAt,
    DateTimeOffset IssuedAt,
    DateTimeOffset ExpiresAt,
    string Id);

/// <summary>Everything the decision depends on, so it can be computed (and tested) as a pure function.</summary>
public sealed class LicenceInputs
{
    public bool SignedIn { get; init; }
    public bool EnforcementEnabled { get; init; }
    public DateTimeOffset Now { get; init; }
    /// <summary>The latest time this installation has seen; used to notice a clock set back.</summary>
    public DateTimeOffset? MaxSeen { get; init; }
    public string OrganizationId { get; init; } = "";
    public string DeviceId { get; init; } = "";

    public LicenceCheckOutcome LastOutcome { get; init; }
    public DateTimeOffset? LastCheckAt { get; init; }
    public DateTimeOffset? LastVerifiedAt { get; init; }
    public ServerLicenceAnswer? Definite { get; init; }
    public VerifiedStatement? Statement { get; init; }

    /// <summary>True once the server has given a definite answer since this sign-in.</summary>
    public bool DefiniteSinceSignIn { get; init; }
    /// <summary>The account's "expired" flag from sign-in. It can only block, never permit.</summary>
    public bool SignInExpired { get; init; }
}

/// <summary>The engine's answer to "may this installation sync now?", as sent to the UI.</summary>
public sealed class LicenceDecision
{
    public string Status { get; set; } = LicenceStatus.Unverified;
    public bool SyncAllowed { get; set; }
    public bool EnforcementEnabled { get; set; }
    public string? PlanName { get; set; }
    public DateTimeOffset? ExpiresAt { get; set; }
    public int? DaysLeft { get; set; }
    public DateTimeOffset? LastVerifiedAt { get; set; }
    public DateTimeOffset? LastCheckAt { get; set; }
    public bool LastCheckSucceeded { get; set; }
    public DateTimeOffset? GraceEndsAt { get; set; }
    public string? Reason { get; set; }
    public int? DeviceLimit { get; set; }
    public int? DevicesUsed { get; set; }
    public List<LicencePackage> Packages { get; set; } = new();
    public string? RenewUrl { get; set; }

    /// <summary>True when syncing is allowed only because enforcement is switched off.</summary>
    [JsonIgnore] public bool WouldBlock { get; set; }

    /// <summary>The sentence returned with a refused sync.</summary>
    [JsonIgnore] public string BlockMessage { get; set; } = "";
}
