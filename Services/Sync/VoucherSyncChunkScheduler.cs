using System;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Chooses how many days each voucher request covers. Tally's date filter works on whole
    /// days (SVFROMDATE/SVTODATE are yyyyMMdd), so windows are whole days: 1 to 31.
    /// Quiet periods grow the window; a window with too many vouchers is halved and retried.
    /// </summary>
    public sealed class VoucherSyncChunkScheduler
    {
        public const int MinDays = 1;
        public const int MaxDays = 31;

        private int _days;
        private int _quietWindows;
        private bool _safeMode;

        /// <param name="initialDays">Days in the first window.</param>
        /// <param name="linesBatchSize">Vouchers per ledger/stock request.</param>
        /// <param name="densityLimit">Most vouchers one window may hold before it is halved.</param>
        public VoucherSyncChunkScheduler(int initialDays = 7, int linesBatchSize = 50, int densityLimit = 2000)
        {
            _days = Math.Clamp(initialDays, MinDays, MaxDays);
            MaxVouchersPerChunk = Math.Clamp(linesBatchSize, 5, 200);
            CoarseDensityLimit = Math.Max(50, densityLimit);
        }

        public int WindowDays => _days;
        public TimeSpan CurrentWindow => TimeSpan.FromDays(_days);
        public TimeSpan MinWindow => TimeSpan.FromDays(MinDays);
        public bool CanShrink => _days > MinDays;
        public int MaxVouchersPerChunk { get; private set; }
        public int CoarseDensityLimit { get; }

        /// <summary>After a window: grow after two quiet ones, halve when overloaded.</summary>
        public void Adjust(int voucherCount, bool overloaded)
        {
            if (overloaded)
            {
                _quietWindows = 0;
                _days = Math.Max(MinDays, _days / 2);
                return;
            }

            if (_safeMode) return;

            if (voucherCount < CoarseDensityLimit / 4)
            {
                if (++_quietWindows >= 2)
                {
                    _days = Math.Min(MaxDays, _days * 2);
                    _quietWindows = 0;
                }
            }
            else
            {
                _quietWindows = 0;
            }
        }

        /// <summary>After repeated failures: one day at a time and smaller line batches.</summary>
        public void ActivateSafeMode()
        {
            _safeMode = true;
            _days = MinDays;
            MaxVouchersPerChunk = Math.Max(5, MaxVouchersPerChunk / 2);
        }

        public void ReduceVoucherCapAndWindow()
        {
            _days = Math.Max(MinDays, _days / 2);
            MaxVouchersPerChunk = Math.Max(5, MaxVouchersPerChunk * 2 / 3);
        }
    }
}
