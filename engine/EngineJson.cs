using System.Text.Json;
using System.Text.Json.Serialization;
using MongoDB.Bson;
using MongoDB.Bson.IO;

namespace Acczite.Engine;

/// <summary>JSON settings shared by every endpoint, the RPC bridge and the event stream.</summary>
public static class EngineJson
{
    public static readonly JsonSerializerOptions Options = Apply(new JsonSerializerOptions());

    public static JsonSerializerOptions Apply(JsonSerializerOptions o)
    {
        o.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
        o.DictionaryKeyPolicy = null;
        o.PropertyNameCaseInsensitive = true;
        o.IncludeFields = true; // value tuples expose Item1/Item2 as fields
        o.ReferenceHandler = ReferenceHandler.IgnoreCycles; // EF entities with back-references
        o.NumberHandling = JsonNumberHandling.AllowNamedFloatingPointLiterals;
        o.DefaultIgnoreCondition = JsonIgnoreCondition.Never;
        o.Converters.Add(new JsonStringEnumConverter());
        o.Converters.Add(new ObjectIdConverter());
        o.Converters.Add(new BsonValueConverterFactory());
        return o;
    }

    private sealed class ObjectIdConverter : JsonConverter<ObjectId>
    {
        public override ObjectId Read(ref Utf8JsonReader reader, Type t, JsonSerializerOptions o)
            => ObjectId.TryParse(reader.GetString(), out var id) ? id : ObjectId.Empty;

        public override void Write(Utf8JsonWriter writer, ObjectId value, JsonSerializerOptions o)
            => writer.WriteStringValue(value.ToString());
    }

    /// <summary>Writes BsonDocument / BsonValue results as plain relaxed JSON.</summary>
    private sealed class BsonValueConverterFactory : JsonConverterFactory
    {
        public override bool CanConvert(Type t) => typeof(BsonValue).IsAssignableFrom(t);

        public override JsonConverter CreateConverter(Type t, JsonSerializerOptions o)
            => (JsonConverter)Activator.CreateInstance(typeof(BsonValueConverter<>).MakeGenericType(t))!;
    }

    private sealed class BsonValueConverter<T> : JsonConverter<T> where T : BsonValue
    {
        private static readonly JsonWriterSettings Relaxed = new() { OutputMode = JsonOutputMode.RelaxedExtendedJson };

        public override T? Read(ref Utf8JsonReader reader, Type t, JsonSerializerOptions o)
        {
            using var doc = JsonDocument.ParseValue(ref reader);
            var raw = doc.RootElement.GetRawText();
            BsonValue value = doc.RootElement.ValueKind == JsonValueKind.Object
                ? BsonDocument.Parse(raw)
                : MongoDB.Bson.Serialization.BsonSerializer.Deserialize<BsonValue>(raw);
            return value as T;
        }

        public override void Write(Utf8JsonWriter writer, T value, JsonSerializerOptions o)
        {
            if (value is null || value.IsBsonNull) { writer.WriteNullValue(); return; }
            writer.WriteRawValue(value.ToJson(Relaxed), skipInputValidation: false);
        }
    }
}
