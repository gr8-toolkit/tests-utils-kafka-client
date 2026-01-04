namespace GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings;

public class PollingSettings
{
    public int Retries { get; set; }
    public int TimeBetweenRetriesMs { get; set; }
}