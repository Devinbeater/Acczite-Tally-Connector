using System.Globalization;
using Acczite20.Services.Sync;
using Xunit;

namespace Acczite.Sync.Tests;

public class TallyValueTests
{
    [Theory]
    [InlineData("-12000.00", -12000.00)]
    [InlineData(" 12000.00", 12000.00)]
    [InlineData("1,180.00", 1180.00)]
    [InlineData("₹ 500", 500)]
    [InlineData("-$100 @ ₹83/$ = -₹8300.00", -8300.00)]
    [InlineData("", 0)]
    [InlineData("-", 0)]
    public void Amount_reads_what_Tally_writes(string text, double expected) =>
        Assert.Equal((decimal)expected, TallyValue.Amount(text));

    [Fact]
    public void Numbers_do_not_depend_on_the_Windows_locale()
    {
        var before = CultureInfo.CurrentCulture;
        try
        {
            // On de-DE "1180.00" would parse as 118000 with the default culture.
            CultureInfo.CurrentCulture = new CultureInfo("de-DE");
            Assert.Equal(1180.00m, TallyValue.Amount("1180.00"));
            Assert.Equal(100m, TallyValue.Rate("100.00/Nos"));
            Assert.Equal(2.5m, TallyValue.Quantity(" 2.5 Kgs"));
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
    }

    [Fact]
    public void Quantity_and_rate_drop_units()
    {
        Assert.Equal(10m, TallyValue.Quantity(" 10 Nos"));
        Assert.Equal(120m, TallyValue.Rate("120.00/Nos"));
    }

    [Fact]
    public void Dates_are_calendar_days_at_midnight_utc()
    {
        var d = TallyValue.Date("20250401")!.Value;
        Assert.Equal(new DateTimeOffset(2025, 4, 1, 0, 0, 0, TimeSpan.Zero), d);
        Assert.Equal(TimeSpan.Zero, d.Offset);
        Assert.Equal(new DateTimeOffset(2025, 4, 1, 0, 0, 0, TimeSpan.Zero), TallyValue.Date("1-Apr-2025"));
        Assert.Null(TallyValue.Date("not a date"));
    }

    [Fact]
    public void Top_level_groups_have_no_parent()
    {
        Assert.Equal(string.Empty, TallyValue.Parent("\u0004 Primary"));
        Assert.Equal("Current Assets", TallyValue.Parent(" Current Assets "));
        Assert.Equal("22", TallyValue.Clean(" 22"));
    }

    [Fact]
    public void Line_error_is_found()
    {
        var doc = TallyValue.LoadXml("<ENVELOPE><BODY><DATA><LINEERROR>Could not find Company 'X'</LINEERROR></DATA></BODY></ENVELOPE>");
        Assert.Equal("Could not find Company 'X'", TallyValue.LineError(doc));
        Assert.Null(TallyValue.LineError(TallyValue.LoadXml("<ENVELOPE/>")));
    }

    [Fact]
    public void Xml_with_tally_control_characters_still_loads()
    {
        var doc = TallyValue.LoadXml("<GROUP NAME=\"Current Assets\"><PARENT>&#4; Primary</PARENT></GROUP>");
        Assert.NotNull(doc);
        Assert.Equal(string.Empty, TallyValue.Parent(doc!.Root!.Element("PARENT")!.Value));
    }
}
