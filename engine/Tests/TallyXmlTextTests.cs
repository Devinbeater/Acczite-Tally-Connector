using System.Text;
using System.Xml;
using System.Xml.Linq;
using Acczite20.Services.Sync;
using Xunit;

namespace Acczite.Engine.Tests;

/// <summary>
/// Real TallyPrime (seen with TallyPrime EDU 1.1.7.2) writes raw 0x03 characters around each
/// group name in PARENTSTRUCTURE. Before this fix every sync stopped at "List of Groups" with
/// "Tally returned unreadable XML".
/// </summary>
public class TallyXmlTextTests
{
    // Shaped like the real reply for "List of Groups": raw \x03 in PARENTSTRUCTURE,
    // and the &#4; character references Tally uses for reserved names.
    private const string GroupsReply =
        "<ENVELOPE><HEADER><VERSION>1</VERSION><STATUS>1</STATUS></HEADER><BODY><DATA><COLLECTION>" +
        "<GROUP NAME=\"Bank Accounts\" RESERVEDNAME=\"Bank Accounts\"><NAME>Bank Accounts</NAME>" +
        "<PARENT TYPE=\"String\">Current Assets</PARENT>" +
        "<PARENTSTRUCTURE TYPE=\"String\">\u0003Bank Accounts\u0003\u0003Current Assets\u0003</PARENTSTRUCTURE>" +
        "<MASTERID TYPE=\"Number\"> 28</MASTERID></GROUP>" +
        "<GROUP NAME=\"Capital Account\"><NAME>Capital Account</NAME>" +
        "<PARENT TYPE=\"String\">&#4; Primary</PARENT>" +
        "<PARENTSTRUCTURE TYPE=\"String\">\u0003Capital Account\u0003</PARENTSTRUCTURE>" +
        "<MASTERID TYPE=\"Number\"> 1</MASTERID></GROUP>" +
        "</COLLECTION></DATA></BODY></ENVELOPE>";

    [Fact]
    public void Plain_xmlreader_rejects_the_real_reply_even_with_CheckCharacters_off()
    {
        // Documents why the cleaner exists: the setting the old code relied on does not cover raw characters.
        var settings = new XmlReaderSettings { CheckCharacters = false };
        using var reader = XmlReader.Create(new StringReader(GroupsReply), settings);
        Assert.Throws<XmlException>(() => XDocument.Load(reader));
    }

    [Fact]
    public void LoadXml_reads_groups_from_the_real_reply()
    {
        var doc = TallyValue.LoadXml(GroupsReply, out var error);

        Assert.Null(error);
        Assert.NotNull(doc);
        var names = doc!.Descendants("GROUP").Select(g => TallyValue.Get(g, "NAME")).ToList();
        Assert.Equal(new[] { "Bank Accounts", "Capital Account" }, names);
        Assert.Equal("Current Assets", TallyValue.Get(doc.Descendants("GROUP").First(), "PARENT"));
    }

    [Fact]
    public void Clean_removes_control_characters_and_counts_them()
    {
        var clean = TallyXmlText.Clean("a\u0003b\u0000c\u0004d\u001Fe￾f", out var removed);
        Assert.Equal("abcdef", clean);
        Assert.Equal(5, removed);
    }

    [Fact]
    public void Clean_keeps_tab_newlines_and_surrogate_pairs()
    {
        var text = "tab\there\r\nline ₹ 😀 end";
        Assert.Same(text, TallyXmlText.Clean(text, out var removed));
        Assert.Equal(0, removed);
    }

    [Fact]
    public void Clean_drops_unpaired_surrogates()
    {
        var clean = TallyXmlText.Clean("a\uD83Db\uDE00c", out var removed);
        Assert.Equal("abc", clean);
        Assert.Equal(2, removed);
    }

    [Fact]
    public void LoadXml_explains_a_failure_with_line_position_and_excerpt()
    {
        var doc = TallyValue.LoadXml("<ENVELOPE>\n<GROUP><NAME>Cash</NAME></GROUPX>\n</ENVELOPE>", out var error);

        Assert.Null(doc);
        Assert.NotNull(error);
        Assert.Contains("Line 2", error);
        Assert.Contains("Near: \"", error);
        Assert.Contains("GROUPX", error);
    }

    [Fact]
    public void LoadXml_reports_an_empty_reply()
    {
        Assert.Null(TallyValue.LoadXml("  ", out var error));
        Assert.Equal("the reply was empty", error);
    }

    [Fact]
    public void Describe_shows_control_characters_visibly()
    {
        var bad = "<A>\u0003x</A>";
        try
        {
            using var reader = XmlReader.Create(new StringReader(bad), new XmlReaderSettings { CheckCharacters = false });
            XDocument.Load(reader);
            Assert.Fail("expected the raw character to be rejected");
        }
        catch (XmlException ex)
        {
            Assert.Contains("\\x03", TallyXmlText.Describe(ex, bad));
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(4096)]
    public async Task Stream_filter_lets_a_streaming_reader_read_the_real_reply(int chunk)
    {
        using var filter = new TallyXmlCharFilter(new ChunkedReader(GroupsReply, chunk));
        using var reader = XmlReader.Create(filter, new XmlReaderSettings { Async = true, CheckCharacters = false });

        // Same loop shape as TallyVoucherRequestExecutor.ReadVouchersAsync: ReadFrom already
        // leaves the reader on the next node, so it must not be followed by another read.
        var names = new List<string>();
        await reader.ReadAsync();
        while (!reader.EOF)
        {
            if (reader.NodeType == XmlNodeType.Element && reader.Name == "GROUP")
            {
                names.Add(TallyValue.Get((XElement)XNode.ReadFrom(reader), "NAME"));
                continue;
            }
            await reader.ReadAsync();
        }

        Assert.Equal(new[] { "Bank Accounts", "Capital Account" }, names);
        Assert.Equal(6, filter.Removed);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(5)]
    public void Stream_filter_keeps_a_surrogate_pair_split_across_reads(int chunk)
    {
        var text = "<A>x😀\u0003y\uD83Dz</A>"; // one valid pair, one control character, one lone high surrogate
        using var filter = new TallyXmlCharFilter(new ChunkedReader(text, chunk));

        Assert.Equal("<A>x😀yz</A>", filter.ReadToEnd());
        Assert.Equal(2, filter.Removed);
    }

    [Fact]
    public void Stream_filter_matches_Clean_on_a_large_reply()
    {
        var sb = new StringBuilder("<ENVELOPE>");
        for (var i = 0; i < 5000; i++) sb.Append("<V><N>\u0003Item ").Append(i).Append(" 😀\u0004</N></V>");
        var xml = sb.Append("</ENVELOPE>").ToString();

        using var filter = new TallyXmlCharFilter(new StringReader(xml));
        Assert.Equal(TallyXmlText.Clean(xml), filter.ReadToEnd());
    }

    /// <summary>Hands out at most <c>chunk</c> characters per read, like a slow network stream.</summary>
    private sealed class ChunkedReader(string text, int chunk) : TextReader
    {
        private int _pos;

        public override int Read(char[] buffer, int index, int count) => Read(buffer.AsSpan(index, count));

        public override int Read(Span<char> buffer)
        {
            var n = Math.Min(Math.Min(chunk, buffer.Length), text.Length - _pos);
            text.AsSpan(_pos, n).CopyTo(buffer);
            _pos += n;
            return n;
        }

        public override ValueTask<int> ReadAsync(Memory<char> buffer, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Read(buffer.Span));

        public override int Peek() => _pos < text.Length ? text[_pos] : -1;
        public override int Read() => _pos < text.Length ? text[_pos++] : -1;
    }
}
