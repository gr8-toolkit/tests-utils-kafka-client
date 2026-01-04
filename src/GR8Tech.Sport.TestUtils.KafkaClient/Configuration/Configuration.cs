using Microsoft.Extensions.Configuration;
using KafkaSettings = GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings.KafkaSettings;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Configuration;

public static class Configuration
{
    public static IConfiguration Configurations { get; }
    public static KafkaSettings? KafkaSettings { get; }

    static Configuration()
    {
        var configFileName = File.Exists("test-settings.json") ? "test-settings" : "appsettings";
        
        Configurations = new ConfigurationBuilder()
            .SetBasePath(Directory.GetCurrentDirectory())
            .AddJsonFile($"{configFileName}.json", false, true)
            .AddJsonFile($"{configFileName}.{Environment.GetEnvironmentVariable("ASPNETCORE_ENVIRONMENT")}.json", true)
            .AddEnvironmentVariables()
            .Build();

        KafkaSettings = Configurations.GetSection("KafkaSettings").Get<KafkaSettings>();

        foreach (var broker in KafkaSettings.KafkaBrokers)
        {
            //Update env for each topic
            if (broker.Value.KafkaTopics.Count > 0)
            {
                foreach (var topic in broker.Value.KafkaTopics.Where(topic => topic.TopicName.Contains("${env}")))
                {
                    topic.TopicName = topic.TopicName.Replace("${env}", broker.Value.Env);
                }
            }
        }
    }
}