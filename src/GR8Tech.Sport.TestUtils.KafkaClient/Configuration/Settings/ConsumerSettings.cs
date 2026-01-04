using Confluent.Kafka;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings;

public sealed class ConsumerSettings
{
    public string TopicName { get; set; }
    public TimeSpan? TimeoutForConsume { get; set; }
    public ConsumerConfig? ConsumerConfig { get; set; }
}