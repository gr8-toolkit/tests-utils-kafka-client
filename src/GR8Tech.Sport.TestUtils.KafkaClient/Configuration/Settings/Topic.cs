namespace GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings;

public sealed class Topic
{
    public string TopicName { get; set; }
    public int? PartitionsCount { get; set; }
    public short? ReplicationFactor { get; set; }
    public string CleanUpPolicy { get; set; }
}