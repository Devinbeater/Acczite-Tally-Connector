using System;
using System.Threading;
using System.Threading.Tasks;

namespace Acczite20.Services.Sync
{
    /// <summary>The answer of a <see cref="ISyncPermissionGate"/>.</summary>
    /// <param name="Allowed">False stops the sync (or prevents it from starting).</param>
    /// <param name="Reason">Shown to the user and logged when the sync is blocked.</param>
    /// <param name="WouldBlock">Allowed only because enforcement is switched off; logged as a warning.</param>
    public sealed record SyncPermission(bool Allowed, string? Reason = null, bool WouldBlock = false)
    {
        public static readonly SyncPermission Allow = new(true);
        public static SyncPermission Block(string reason) => new(false, reason);
    }

    /// <summary>
    /// Decides whether this organisation may sync now (e.g. licence enforcement). The sync engine
    /// asks before every run — manual start, each background cycle, the continuous loop and
    /// dead-letter retries all go through the same entry point — and again during a run, between
    /// voucher windows, at most every <see cref="SyncPermissionGateDefaults.RecheckInterval"/>.
    ///
    /// Implementations should answer quickly from their own cache and must not throw: an exception
    /// is treated as "blocked" (there is no fail-open path).
    /// </summary>
    public interface ISyncPermissionGate
    {
        ValueTask<SyncPermission> CheckAsync(Guid organizationId, SyncOwner owner, CancellationToken ct);
    }

    public static class SyncPermissionGateDefaults
    {
        public static readonly TimeSpan RecheckInterval = TimeSpan.FromMinutes(5);
    }

    /// <summary>Used when the host registers no gate (the WPF app today): every sync is allowed.</summary>
    public sealed class AllowAllSyncPermissionGate : ISyncPermissionGate
    {
        public static readonly AllowAllSyncPermissionGate Instance = new();
        public ValueTask<SyncPermission> CheckAsync(Guid organizationId, SyncOwner owner, CancellationToken ct) =>
            ValueTask.FromResult(SyncPermission.Allow);
    }

    /// <summary>Thrown inside a run when the gate withdraws permission; the run fails with the reason.</summary>
    public sealed class SyncBlockedException : Exception
    {
        public SyncBlockedException(string reason) : base(reason) { }
    }
}
