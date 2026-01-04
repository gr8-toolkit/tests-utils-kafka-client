namespace GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings;

public sealed class KafkaSettings
{
    public Dictionary<string, BrokerSettings> KafkaBrokers { get; set; }
    public CleanUpTopicSettings CleanUpTopicSettings { get; set; }
    public TimeSpan KafkaConnectionTimeOutTimeSpan { get; set; }
}