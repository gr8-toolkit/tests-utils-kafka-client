using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry.Serdes;
using Google.Protobuf;
using static GR8Tech.Sport.TestUtils.KafkaClient.Extentions.KafkaSettingsExtension;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Implementations;

public sealed class KafkaConsumerProtobuf<TKey, TValue> : KafkaConsumer<TKey, TValue>
    where TKey : class, IMessage<TKey>, new()
    where TValue : class, IMessage<TValue>, new()
{
    public KafkaConsumerProtobuf(string consumerName, string kafkaBrokerName = "local") 
    {
        TopicName = GetTopicName(kafkaBrokerName, consumerName, GetEnv(kafkaBrokerName));
        Name = $"{nameof(KafkaConsumerProtobuf<TKey, TValue>)}";
        _settings = GetConsumerSettings(Name, TopicName, kafkaBrokerName, consumerName);
        
        var consumerBuilder = new ConsumerBuilder<TKey, TValue>(_settings.ConsumerConfig);
        
        _consumer = consumerBuilder
            .SetKeyDeserializer(new ProtobufDeserializer<TKey>().AsSyncOverAsync())
            .SetValueDeserializer(new ProtobufDeserializer<TValue>().AsSyncOverAsync())
            .Build();

        _consumer.Subscribe(TopicName);
    }
}