using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using FormatTypes = GR8Tech.Sport.TestUtils.KafkaClient.Enums.FormatTypes;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Extentions;

internal static class SerializerExtension
{
    internal static ProducerBuilder<TKey,TValue> SetKeySerializer<TKey,TValue>(
        this ProducerBuilder<TKey,TValue> builder, 
        FormatTypes type, 
        string kafkaBroker)
    {
        return type switch
        {
            FormatTypes.Avro => builder.SetKeySerializer(new AvroSerializer<TKey>(GetSchemaRegistryClient(kafkaBroker)).AsSyncOverAsync()),
            FormatTypes.JSONWithStringEnum => builder.SetKeySerializer(new Serializers.UTF8JsonSerializer<TKey>(true)),
            FormatTypes.JSON => builder.SetKeySerializer(new Serializers.UTF8JsonSerializer<TKey>(false)),
            FormatTypes.Default => builder,
            _ => throw new ArgumentOutOfRangeException(nameof(type), type, null)
        };
    }
    internal static ProducerBuilder<TKey,TValue> SetValueSerializer<TKey,TValue>(
        this ProducerBuilder<TKey,TValue> builder, 
        FormatTypes type, 
        string kafkaBroker)
    {
        return type switch
        {
            FormatTypes.Avro => builder.SetValueSerializer(new AvroSerializer<TValue>(GetSchemaRegistryClient(kafkaBroker)).AsSyncOverAsync()),
            FormatTypes.JSONWithStringEnum => builder.SetValueSerializer(new Serializers.UTF8JsonSerializer<TValue>(true)),
            FormatTypes.JSON => builder.SetValueSerializer(new Serializers.UTF8JsonSerializer<TValue>(false)),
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