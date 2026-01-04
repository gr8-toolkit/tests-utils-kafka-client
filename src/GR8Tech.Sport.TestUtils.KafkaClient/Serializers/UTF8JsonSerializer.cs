using System.Text;
using Confluent.Kafka;
using Newtonsoft.Json;
using Newtonsoft.Json.Converters;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Serializers;

public class UTF8JsonSerializer<T> : ISerializer<T>, IDeserializer<T>
{
    private bool _stringEnumConverter;
        
    public UTF8JsonSerializer(bool isStringEnumConverter = false)
    {
        _stringEnumConverter = isStringEnumConverter;
    }

    public byte[] Serialize(T data, SerializationContext context)
    {
        var settings = new JsonSerializerSettings
        {
            Formatting = Formatting.None,
        };

        if (_stringEnumConverter)
            settings.Converters.Add(new StringEnumConverter());

        return Encoding.UTF8.GetBytes(JsonConvert.SerializeObject(data, settings));
    }

    public T Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (isNull) return default;

        var settings = new JsonSerializerSettings
        {
            Formatting = Formatting.None,
        };

        if (_stringEnumConverter)
            settings.Converters.Add(new StringEnumConverter());

        var s = Encoding.UTF8.GetString(data);

        return JsonConvert.DeserializeObject<T>(s, settings);
    }
}