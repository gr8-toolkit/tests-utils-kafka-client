using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Google.Protobuf;
using static GR8Tech.Sport.TestUtils.KafkaClient.Extentions.KafkaSettingsExtension;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Implementations;

public sealed class KafkaProducerProtobuf<TKey, TValue> : KafkaProducer<TKey, TValue>
    where TKey : class, IMessage<TKey>, new()
    where TValue : class, IMessage<TValue>, new()
{
    public KafkaProducerProtobuf(string producerName, string kafkaBrokerName = "local")
    {
        TopicName = GetTopicName(kafkaBrokerName, producerName, GetEnv(kafkaBrokerName));
        Name = $"{nameof(KafkaProducerProtobuf<TKey, TValue>)}";
        _settings = GetProducerSettings(Name, TopicName, kafkaBrokerName, producerName);

        var producerBuilder = new ProducerBuilder<TKey, TValue>(_settings.ProducerConfig);
        var schemaRegistryConfig = new SchemaRegistryConfig
        {
            Url = Configuration.Configuration.KafkaSettings.KafkaBrokers[kafkaBrokerName].SchemaRegistryUrl
        };
        var schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryConfig);
        
        _producer = producerBuilder
            .SetKeySerializer(new ProtobufSerializer<TKey>(schemaRegistryClient).AsSyncOverAsync())
            .SetValueSerializer(new ProtobufSerializer<TValue>(schemaRegistryClient).AsSyncOverAsync())
            .Build();
    }

}