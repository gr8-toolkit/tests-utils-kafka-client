using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using FormatTypes = GR8Tech.Sport.TestUtils.KafkaClient.Enums.FormatTypes;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Extentions;

internal static class DeserializerExtension
{
    internal static ConsumerBuilder<TKey,TValue> SetKeyDeserializer<TKey,TValue>(
        this ConsumerBuilder<TKey,TValue> builder,
        FormatTypes type,
        string kafkaBroker)
    {
        return type switch
        {
            FormatTypes.Avro => builder.SetKeyDeserializer(new AvroDeserializer<TKey>(GetSchemaRegistryClient(kafkaBroker)).AsSyncOverAsync()),
            FormatTypes.JSONWithStringEnum => builder.SetKeyDeserializer(new Serializers.UTF8JsonSerializer<TKey>(true)),
            FormatTypes.JSON => builder.SetKeyDeserializer(new Serializers.UTF8JsonSerializer<TKey>(false)),
            FormatTypes.Default => builder,
            _ => throw new ArgumentOutOfRangeException(nameof(type), type, null)
        };
    }
    internal static ConsumerBuilder<TKey,TValue> SetValueDeserializer<TKey,TValue>(
        this ConsumerBuilder<TKey,TValue> builder,
        FormatTypes type,
        string kafkaBroker)
    {
        return type switch
        {
            FormatTypes.Avro => builder.SetValueDeserializer(new AvroDeserializer<TValue>(GetSchemaRegistryClient(kafkaBroker)).AsSyncOverAsync()),
            FormatTypes.JSONWithStringEnum => builder.SetValueDeserializer(new Serializers.UTF8JsonSerializer<TValue>(true)),
            FormatTypes.JSON => builder.SetValueDeserializer(new Serializers.UTF8JsonSerializer<TValue>(false)),
            FormatTypes.Default => builder,
            _ => throw new ArgumentOutOfRangeException(nameof(type), type, null)
        };
    }
    
    private static CachedSchemaRegistryClient GetSchemaRegistryClient(string kafkaBroker)
    {
        var schemaRegistryConfig = new SchemaRegistryConfig
        {
            Url = Configuration.Configuration.KafkaSettings?.KafkaBrokers[kafkaBroker].SchemaRegistryUrl
        };
        return new CachedSchemaRegistryClient(schemaRegistryConfig);
    }
}