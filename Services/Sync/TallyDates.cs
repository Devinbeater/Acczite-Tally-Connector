using System;
using System.Globalization;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Date ranges as Tally needs them in a request.
    ///
    /// TallyPrime in Educational mode only works with the 1st, 2nd and 31st of a month: any other
    /// date in a request becomes empty (checked on TallyPrime EDU 1.1.7.2: $$Date:"7-Apr-2026" is
    /// empty, a voucher filter up to the 7th returns nothing, and a ledger list sent with a range
    /// of 29–30 Nov made Tally stop answering). So in Educational mode each range is widened to
    /// the nearest such days: the request may return a few extra vouchers, which the sync handles
    /// (they are upserted), but never misses one. Licensed Tally gets the exact range.
    /// </summary>
    public static class TallyDates
    {
        public const string Format = "yyyyMMdd";

        /// <summary>True for a day Tally accepts in Educational mode.</summary>
        public static bool IsEducationalDay(DateTime date) => date.Day is 1 or 2 or 31;

        /// <summary>The latest day on or before <paramref name="date"/> that Educational mode accepts.</summary>
        public static DateTime EducationalFloor(DateTime date)
        {
            var d = date.Date;
            if (IsEducationalDay(d)) return d;
            return new DateTime(d.Year, d.Month, 2);
        }

        /// <summary>The earliest day on or after <paramref name="date"/> that Educational mode accepts.</summary>
        public static DateTime EducationalCeiling(DateTime date)
        {
            var d = date.Date;
            if (IsEducationalDay(d)) return d;
            return DateTime.DaysInMonth(d.Year, d.Month) == 31
                ? new DateTime(d.Year, d.Month, 31)
                : new DateTime(d.Year, d.Month, 1).AddMonths(1);
        }

        /// <summary>
        /// The yyyyMMdd range to send. In Educational mode the start moves back and the end moves
        /// forward to days Tally accepts; a value that is not a yyyyMMdd date is returned unchanged.
        /// </summary>
        public static (string? From, string? To) ForRequest(string? from, string? to, bool educational)
        {
            if (!educational) return (from, to);
            return (Shift(from, EducationalFloor), Shift(to, EducationalCeiling));
        }

        private static string? Shift(string? value, Func<DateTime, DateTime> move) =>
            DateTime.TryParseExact(value, Format, CultureInfo.InvariantCulture, DateTimeStyles.None, out var d)
                ? move(d).ToString(Format, CultureInfo.InvariantCulture)
                : value;
    }
}
