using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;

namespace Acczite20.Services.Sync
{
    public class SyncControlService : ISyncControlService
    {
        private readonly ConcurrentDictionary<Guid, SyncState> _states = new();
        private readonly ConcurrentDictionary<Guid, object> _locks = new();

        public SyncState GetState(Guid orgId)
        {
            return _states.GetOrAdd(orgId, id => new SyncState
            {
                OrgId = id,
                StartedAt = DateTime.UtcNow
            });
        }

        private object GetLock(Guid orgId) => _locks.GetOrAdd(orgId, _ => new object());

        public bool TryStart(Guid orgId, SyncOwner owner, Guid runId)
        {
            lock (GetLock(orgId))
            {
                var state = GetState(orgId);

                // Permissive re-entry for SAME execution chain. A paused or stopping run still
                // owns the organisation: starting a second one beside it would interleave writes.
                if (state.CurrentRunId != null &&
                    (state.Status == SyncLifecycle.Starting || state.Status == SyncLifecycle.Running ||
                     state.Status == SyncLifecycle.Paused || state.Status == SyncLifecycle.Pausing ||
                     state.Status == SyncLifecycle.Stopping))
                {
                    if (state.CurrentRunId == runId) return true;
                    return false; // REAL conflict
                }

                state.Cts?.Cancel();
                state.Cts = new CancellationTokenSource();

                // A run that was paused and then cancelled left the pause gate taken; open it,
                // or every later run would wait at the first pause check forever.
                if (state.PauseGate.CurrentCount == 0)
                    state.PauseGate.Release();
                state.IsPaused = false;
                state.Status = SyncLifecycle.Starting;
                state.Owner = owner;
                state.CurrentRunId = runId;
                state.StartedAt = DateTime.UtcNow;
                state.LastHeartbeat = DateTime.UtcNow;
                state.FirstHeartbeatDeadline = DateTime.UtcNow.AddMinutes(2);
                state.LastProgressCount = 0;
                state.LastProgressTime = DateTime.UtcNow;
                state.CurrentPhase = "Initializing";

                return true;
            }
        }

        public void EnsureOwnership(Guid orgId, Guid runId)
        {
            var state = GetState(orgId);
            if (state.CurrentRunId != runId)
            {
                throw new InvalidOperationException($"CRITICAL: Sync execution chain [RunId={runId}] lost ownership of Organization [OrgId={orgId}]. Active lease belongs to [RunId={state.CurrentRunId ?? Guid.Empty}]. Execution aborted.");
            }
        }

        public void UpdateHeartbeat(Guid orgId, Guid runId, string stage, int recordsProcessed = 0)
        {
            var state = GetState(orgId);
            if (state.CurrentRunId != runId) return;

            state.LastHeartbeat = DateTime.UtcNow;

            // When the stage changes, the previous stage completed successfully — snapshot it.
            if (!string.IsNullOrEmpty(state.CurrentPhase) && state.CurrentPhase != stage)
                state.LastCompletedStage = state.CurrentPhase;

            state.CurrentPhase = stage;

            // Tweak 2: advance progress cursor only when new records are reported
            if (recordsProcessed > state.LastProgressCount)
            {
                state.LastProgressCount = recordsProcessed;
                state.LastProgressTime = DateTime.UtcNow;
            }
        }

        public void Complete(Guid orgId, Guid runId, SyncLifecycle finalStatus)
        {
            lock (GetLock(orgId))
            {
                var state = GetState(orgId);
                if (state.CurrentRunId == runId)
                {
                    state.Status = finalStatus;
                    state.CurrentRunId = null;
                    state.CurrentPhase = finalStatus == SyncLifecycle.Completed ? "Idle" : $"Terminated ({finalStatus})";
                    if (state.PauseGate.CurrentCount == 0)
                        state.PauseGate.Release();
                    state.IsPaused = false;
                }
            }
        }

        public async Task PauseAsync(Guid orgId)
        {
            var state = GetState(orgId);

            if (!state.IsPaused)
            {
                state.IsPaused = true;
                state.Status = SyncLifecycle.Paused;

                await state.PauseGate.WaitAsync();
            }
        }

        public void Resume(Guid orgId)
        {
            var state = GetState(orgId);

            if (state.IsPaused)
            {
                if (state.PauseGate.CurrentCount == 0)
                    state.PauseGate.Release();

                state.IsPaused = false;
                state.Status = SyncLifecycle.Running;
            }
        }

        public void CancelSync(Guid orgId)
        {
            var state = GetState(orgId);

            if (state.CurrentRunId != null)
                state.Status = SyncLifecycle.Stopping;
            state.Cts.Cancel();

            // A paused run is waiting on the gate; let it wake up and see the cancellation.
            if (state.IsPaused && state.PauseGate.CurrentCount == 0)
            {
                state.PauseGate.Release();
                state.IsPaused = false;
            }
        }

        public SyncLifecycle GetStatus(Guid orgId)
        {
            return GetState(orgId).Status;
        }
    }

    public static class SyncControlExtensions
    {
        /// <summary>
        /// Records that the run is still moving (a window or batch finished), so the
        /// watchdog does not take a long stretch of empty history for a stalled sync.
        /// </summary>
        public static void BumpProgress(this ISyncControlService control, Guid orgId, Guid runId, string stage)
        {
            var state = control.GetState(orgId);
            control.UpdateHeartbeat(orgId, runId, stage, state.LastProgressCount + 1);
        }
    }
}
