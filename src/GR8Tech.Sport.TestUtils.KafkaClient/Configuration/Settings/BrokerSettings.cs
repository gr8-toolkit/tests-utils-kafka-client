namespace GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings;

public sealed class BrokerSettings
{
    public string Env { get; set; }
    public string BootstrapServer { get; set; }
    public string SchemaRegistryUrl { get; set; }
    public List<Topic> KafkaTopics { get; set; }
    public ConsumerSettings DefaultConsumer { get; set; }
    public Dictionary<string, ConsumerSettings> Consumers { get; set; }
    public ProducerSettings DefaultProducer { get; set; }
    public Dictionary<string, ProducerSettings> Producers { get; set; }
}