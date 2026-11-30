using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Makes Tally's XML replies parseable.
    ///
    /// Real TallyPrime writes raw control characters into its replies, for example 0x03 around
    /// each group name in PARENTSTRUCTURE, a field it adds even when the request does not ask for it.
    /// XML 1.0 does not allow them, and .NET's XmlReader rejects them even with
    /// CheckCharacters = false: that setting only relaxes character references such as "&amp;#4;",
    /// never a raw character in the text. So every reply passes through here before it is parsed.
    /// Valid surrogate pairs (characters outside the Basic Multilingual Plane) are kept.
    /// </summary>
    public static class TallyXmlText
    {
        /// <summary>True for a single UTF-16 unit allowed in XML 1.0 (surrogates are handled separately).</summary>
        public static bool IsAllowed(char c) =>
            c == '\t' || c == '\n' || c == '\r' ||
            (c >= 0x20 && c <= 0xD7FF) ||
            (c >= 0xE000 && c <= 0xFFFD);

        public static string Clean(string? xml) => Clean(xml, out _);

        /// <summary>Removes characters XML does not allow. <paramref name="removed"/> counts them.</summary>
        public static string Clean(string? xml, out int removed)
        {
            removed = 0;
            if (string.IsNullOrEmpty(xml)) return string.Empty;

            var first = FirstInvalid(xml);
            if (first < 0) return xml;

            var sb = new StringBuilder(xml.Length);
            sb.Append(xml, 0, first);
            for (var i = first; i < xml.Length; i++)
            {
                var c = xml[i];
                if (IsAllowed(c)) { sb.Append(c); continue; }
                if (char.IsHighSurrogate(c) && i + 1 < xml.Length && char.IsLowSurrogate(xml[i + 1]))
                {
                    sb.Append(c).Append(xml[i + 1]);
                    i++;
                    continue;
                }
                removed++;
            }
            return sb.ToString();
        }

        private static int FirstInvalid(string s)
        {
            for (var i = 0; i < s.Length; i++)
            {
                var c = s[i];
                if (IsAllowed(c)) continue;
                if (char.IsHighSurrogate(c) && i + 1 < s.Length && char.IsLowSurrogate(s[i + 1])) { i++; continue; }
                return i;
            }
            return -1;
        }

        /// <summary>
        /// A one-line explanation of why <paramref name="xml"/> could not be parsed: the parser's
        /// message, the line and position, and a short excerpt around that position with control
        /// characters shown as \xNN. Written to the sync log so a failure can be diagnosed without
        /// the whole reply.
        /// </summary>
        public static string Describe(Exception ex, string? xml)
        {
            var message = ex.Message.Replace('\r', ' ').Replace('\n', ' ').Trim();
            if (ex is not XmlException xe || xe.LineNumber <= 0 || string.IsNullOrEmpty(xml))
                return message;

            var offset = OffsetOf(xml, xe.LineNumber, xe.LinePosition);
            if (offset < 0) return message;

            var start = Math.Max(0, offset - 40);
            var end = Math.Min(xml.Length, offset + 40);
            return $"{message} Near: \"{Visible(xml.AsSpan(start, end - start))}\"";
        }

        private static int OffsetOf(string xml, int line, int position)
        {
            var current = 1;
            var i = 0;
            while (current < line)
            {
                var next = xml.IndexOf('\n', i);
                if (next < 0) return -1;
                i = next + 1;
                current++;
            }
            var offset = i + Math.Max(0, position - 1);
            return offset <= xml.Length ? Math.Min(offset, xml.Length - 1) : -1;
        }

        private static string Visible(ReadOnlySpan<char> text)
        {
            var sb = new StringBuilder(text.Length + 16);
            foreach (var c in text)
            {
                if (c == '\n' || c == '\r' || c == '\t') sb.Append(' ');
                else if (c < 0x20 || c == 0x7F || (c >= 0xFFFE)) sb.Append("\\x").Append(((int)c).ToString("X2"));
                else sb.Append(c);
            }
            return sb.ToString();
        }
    }

    /// <summary>
    /// A <see cref="TextReader"/> that drops characters XML does not allow, for replies that are
    /// parsed as a stream (voucher passes can be large). Same rules as <see cref="TallyXmlText.Clean(string?)"/>,
    /// including surrogate pairs that are split across two reads.
    /// </summary>
    public sealed class TallyXmlCharFilter : TextReader
    {
        private readonly TextReader _inner;
        private readonly char[] _raw = new char[16 * 1024];
        private readonly char[] _out = new char[16 * 1024 + 1];
        private int _outPos;
        private int _outLen;
        private char? _pendingHigh;
        private bool _eof;

        public TallyXmlCharFilter(TextReader inner) => _inner = inner ?? throw new ArgumentNullException(nameof(inner));

        /// <summary>How many characters have been removed so far.</summary>
        public long Removed { get; private set; }

        public override int Peek() => Fill() ? _out[_outPos] : -1;

        public override int Read() => Fill() ? _out[_outPos++] : -1;

        public override int Read(char[] buffer, int index, int count) => Read(buffer.AsSpan(index, count));

        public override int Read(Span<char> buffer)
        {
            if (buffer.IsEmpty || !Fill()) return 0;
            return Drain(buffer);
        }

        public override Task<int> ReadAsync(char[] buffer, int index, int count) =>
            ReadAsync(buffer.AsMemory(index, count)).AsTask();

        public override async ValueTask<int> ReadAsync(Memory<char> buffer, CancellationToken cancellationToken = default)
        {
            if (buffer.IsEmpty || !await FillAsync(cancellationToken).ConfigureAwait(false)) return 0;
            return Drain(buffer.Span);
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing) _inner.Dispose();
            base.Dispose(disposing);
        }

        private int Drain(Span<char> buffer)
        {
            var n = Math.Min(buffer.Length, _outLen - _outPos);
            _out.AsSpan(_outPos, n).CopyTo(buffer);
            _outPos += n;
            return n;
        }

        private bool Fill()
        {
            while (_outPos >= _outLen)
            {
                if (_eof) return false;
                Filter(_inner.Read(_raw, 0, _raw.Length));
            }
            return true;
        }

        private async ValueTask<bool> FillAsync(CancellationToken ct)
        {
            while (_outPos >= _outLen)
            {
                if (_eof) return false;
                Filter(await _inner.ReadAsync(_raw.AsMemory(), ct).ConfigureAwait(false));
            }
            return true;
        }

        private void Filter(int read)
        {
            _outPos = 0;
            _outLen = 0;

            if (read <= 0)
            {
                _eof = true;
                if (_pendingHigh != null) { _pendingHigh = null; Removed++; } // unpaired at the very end
                return;
            }

            for (var i = 0; i < read; i++)
            {
                var c = _raw[i];
                if (_pendingHigh is char high)
                {
                    _pendingHigh = null;
                    if (char.IsLowSurrogate(c))
                    {
                        _out[_outLen++] = high;
                        _out[_outLen++] = c;
                        continue;
                    }
                    Removed++; // the held high surrogate had no partner
                }

                if (TallyXmlText.IsAllowed(c)) _out[_outLen++] = c;
                else if (char.IsHighSurrogate(c)) _pendingHigh = c; // decided by the next character
                else Removed++;
            }
        }
    }
}
