using Confluent.Kafka;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings;

public sealed class ProducerSettings
{
    public string TopicName { get; set; }

    public ProducerConfig? ProducerConfig { get; set; }
}