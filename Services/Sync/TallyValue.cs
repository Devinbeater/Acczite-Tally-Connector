using System;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Xml;
using System.Xml.Linq;

namespace Acczite20.Services.Sync
{
    /// <summary>
    /// Reads values the way Tally writes them, independent of the Windows locale.
    /// Tally always writes numbers with '.' as the decimal point, dates as yyyyMMdd,
    /// pads numbers with spaces (" 22"), and marks top-level groups with "&#4; Primary".
    /// </summary>
    public static class TallyValue
    {
        private static readonly CultureInfo Invariant = CultureInfo.InvariantCulture;

        /// <summary>Removes control characters (Tally emits &#4; and similar) and trims.</summary>
        public static string Clean(string? value)
        {
            if (string.IsNullOrEmpty(value)) return string.Empty;
            var hasControl = false;
            foreach (var c in value)
            {
                if (c < 0x20 && c != '\t') { hasControl = true; break; }
            }
            if (!hasControl) return value.Trim();

            var sb = new StringBuilder(value.Length);
            foreach (var c in value)
            {
                if (c >= 0x20 || c == '\t') sb.Append(c);
            }
            return sb.ToString().Trim();
        }

        /// <summary>A group or ledger parent; "Primary" (Tally's top level) becomes empty.</summary>
        public static string Parent(string? value)
        {
            var parent = Clean(value);
            return string.Equals(parent, "Primary", StringComparison.OrdinalIgnoreCase) ? string.Empty : parent;
        }

        public static bool IsYes(string? value) =>
            string.Equals(Clean(value), "Yes", StringComparison.OrdinalIgnoreCase);

        /// <summary>
        /// A signed amount exactly as Tally gives it (negative = debit for ledger amounts).
        /// Handles "1,180.00", " -12000.00", "₹ 500", and forex "-$100 @ ₹83/$ = -₹8300.00"
        /// (the value after the last '=' is the amount in the company currency).
        /// </summary>
        public static decimal Amount(string? value)
        {
            var text = Clean(value);
            if (text.Length == 0) return 0m;

            var eq = text.LastIndexOf('=');
            if (eq >= 0) text = text[(eq + 1)..];

            return ParseLeadingNumber(text);
        }

        /// <summary>Quantity such as " 10 Nos" or "2.5 Kgs" → 10 / 2.5.</summary>
        public static decimal Quantity(string? value) => ParseLeadingNumber(Clean(value));

        /// <summary>Rate such as "100.00/Nos" → 100.</summary>
        public static decimal Rate(string? value)
        {
            var text = Clean(value);
            var slash = text.IndexOf('/');
            if (slash >= 0) text = text[..slash];
            return ParseLeadingNumber(text);
        }

        public static long Long(string? value)
        {
            var text = Clean(value);
            return long.TryParse(text, NumberStyles.Integer, Invariant, out var n) ? n : 0;
        }

        /// <summary>
        /// A Tally date (yyyyMMdd, or d-MMM-yyyy / d-MMM-yy in some reports) as midnight UTC.
        /// Stored as UTC midnight so the calendar date is the same everywhere it is read.
        /// </summary>
        public static DateTimeOffset? Date(string? value)
        {
            var text = Clean(value);
            if (text.Length == 0) return null;

            string[] formats = { "yyyyMMdd", "d-MMM-yyyy", "d-MMM-yy", "dd-MMM-yyyy", "yyyy-MM-dd" };
            if (DateTime.TryParseExact(text, formats, Invariant, DateTimeStyles.None, out var d))
                return new DateTimeOffset(d.Year, d.Month, d.Day, 0, 0, 0, TimeSpan.Zero);
            return null;
        }

        /// <summary>Date-only value for a calendar day, at midnight UTC.</summary>
        public static DateTimeOffset Day(DateTimeOffset value) =>
            new DateTimeOffset(value.Year, value.Month, value.Day, 0, 0, 0, TimeSpan.Zero);

        private static decimal ParseLeadingNumber(string text)
        {
            if (string.IsNullOrEmpty(text)) return 0m;

            var sb = new StringBuilder(text.Length);
            var started = false;
            foreach (var c in text)
            {
                if (char.IsDigit(c) || c == '.')
                {
                    sb.Append(c);
                    started = true;
                }
                else if (c == '-' && !started)
                {
                    sb.Append(c);
                }
                else if (c == ',' && started)
                {
                    // thousands separator: skip
                }
                else if (started)
                {
                    break; // end of the number ("10 Nos")
                }
                // currency symbols and spaces before the number are skipped
            }

            var token = sb.ToString();
            if (token == "-" || token.Length == 0) return 0m;
            return decimal.TryParse(token, NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint, Invariant, out var n) ? n : 0m;
        }

        /// <summary>First child element with this name (case-insensitive), or the attribute.</summary>
        public static string Get(XElement? parent, string name)
        {
            if (parent == null) return string.Empty;
            foreach (var child in parent.Elements())
            {
                if (child.Name.LocalName.Equals(name, StringComparison.OrdinalIgnoreCase))
                    return Clean(child.Value);
            }
            foreach (var attr in parent.Attributes())
            {
                if (attr.Name.LocalName.Equals(name, StringComparison.OrdinalIgnoreCase))
                    return Clean(attr.Value);
            }
            return string.Empty;
        }

        public static System.Collections.Generic.IEnumerable<XElement> Children(XElement parent, params string[] names) =>
            parent.Elements().Where(e => names.Any(n => e.Name.LocalName.Equals(n, StringComparison.OrdinalIgnoreCase)));

        /// <summary>Parses a Tally response leniently (Tally emits &#4; and other invalid characters).</summary>
        public static XDocument? LoadXml(string? xml) => LoadXml(xml, out _);

        /// <summary>
        /// Parses a Tally response leniently. Raw control characters, which real Tally writes and
        /// XML forbids, are removed first (<see cref="TallyXmlText"/>); character references such as
        /// "&amp;#4;" are allowed by CheckCharacters = false. On failure returns null and sets
        /// <paramref name="error"/> to the reason, with line, position and a short excerpt.
        /// </summary>
        public static XDocument? LoadXml(string? xml, out string? error)
        {
            error = null;
            if (string.IsNullOrWhiteSpace(xml))
            {
                error = "the reply was empty";
                return null;
            }

            var clean = TallyXmlText.Clean(xml);
            try
            {
                var settings = new XmlReaderSettings { CheckCharacters = false, DtdProcessing = DtdProcessing.Ignore };
                using var sr = new System.IO.StringReader(clean);
                using var reader = XmlReader.Create(sr, settings);
                return XDocument.Load(reader);
            }
            catch (Exception ex)
            {
                error = TallyXmlText.Describe(ex, clean);
                return null;
            }
        }

        /// <summary>The LINEERROR text when Tally refused the request, otherwise null.</summary>
        public static string? LineError(XDocument? doc) =>
            doc?.Descendants().FirstOrDefault(e => e.Name.LocalName.Equals("LINEERROR", StringComparison.OrdinalIgnoreCase))?.Value?.Trim();
    }

    /// <summary>Tally answered, but refused the request (LINEERROR), e.g. "Could not find Company".</summary>
    public sealed class TallyRequestException : Exception
    {
        /// <summary>True when trying again may help (no answer, cut-off stream); false when
        /// Tally answered with a refusal that will repeat (wrong company, bad request).</summary>
        public bool Transient { get; }

        public TallyRequestException(string message, bool transient = false) : base(message)
        {
            Transient = transient;
        }
    }
}
