namespace GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings;

public sealed class CleanUpTopicSettings
{
    public bool IsCleanUpEnabled { get; set; }
    public int FromMessageCount { get; set; }
}