using Acczite20.Services.Sync;
using Xunit;

namespace Acczite.Engine.Tests;

/// <summary>
/// TallyPrime in Educational mode accepts only the 1st, 2nd and 31st of a month as dates.
/// A range sent to it must be widened to such days so that no voucher is missed.
/// </summary>
public class TallyDatesTests
{
    [Theory]
    [InlineData("20260401", "20260401")] // allowed days stay
    [InlineData("20260402", "20260402")]
    [InlineData("20260831", "20260831")]
    [InlineData("20260403", "20260402")] // otherwise back to the 2nd of the month
    [InlineData("20260430", "20260402")]
    [InlineData("20261109", "20261102")]
    public void Start_moves_back_to_an_allowed_day(string from, string expected) =>
        Assert.Equal(expected, TallyDates.ForRequest(from, null, educational: true).From);

    [Theory]
    [InlineData("20260401", "20260401")] // allowed days stay
    [InlineData("20260402", "20260402")]
    [InlineData("20260731", "20260731")]
    [InlineData("20260407", "20260501")] // April has 30 days: on to 1 May
    [InlineData("20260430", "20260501")]
    [InlineData("20260708", "20260731")] // July has 31 days: the 31st
    [InlineData("20261130", "20261201")]
    [InlineData("20261231", "20261231")]
    [InlineData("20261215", "20261231")]
    [InlineData("20260215", "20260301")] // February
    [InlineData("20281230", "20281231")]
    public void End_moves_forward_to_an_allowed_day(string to, string expected) =>
        Assert.Equal(expected, TallyDates.ForRequest(null, to, educational: true).To);

    [Fact]
    public void Licensed_tally_gets_the_exact_range()
    {
        Assert.Equal(("20260403", "20260407"), TallyDates.ForRequest("20260403", "20260407", educational: false));
    }

    [Fact]
    public void Widened_range_always_contains_the_original()
    {
        var start = new DateTime(2026, 1, 1);
        for (var i = 0; i < 800; i++)
        {
            var from = start.AddDays(i);
            for (var len = 0; len < 40; len += 3)
            {
                var to = from.AddDays(len);
                var (f, t) = TallyDates.ForRequest(from.ToString("yyyyMMdd"), to.ToString("yyyyMMdd"), educational: true);
                var wf = DateTime.ParseExact(f!, "yyyyMMdd", null);
                var wt = DateTime.ParseExact(t!, "yyyyMMdd", null);
                Assert.True(wf <= from && wt >= to, $"{from:yyyyMMdd}-{to:yyyyMMdd} widened to {f}-{t}");
                Assert.True(TallyDates.IsEducationalDay(wf) && TallyDates.IsEducationalDay(wt), $"{f}-{t} uses a day Educational mode rejects");
                Assert.True((from - wf).TotalDays <= 29 && (wt - to).TotalDays <= 29, $"{f}-{t} widened more than a month");
            }
        }
    }

    [Fact]
    public void Values_that_are_not_dates_pass_through()
    {
        Assert.Equal(("", null), TallyDates.ForRequest("", null, educational: true));
        Assert.Equal(("1-Apr-2026", "x"), TallyDates.ForRequest("1-Apr-2026", "x", educational: true));
    }
}
