using Confluent.Kafka;
using Serilog;
using BrokerSettings = GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings.BrokerSettings;
using ConsumerSettings = GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings.ConsumerSettings;
using ProducerSettings = GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings.ProducerSettings;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Extentions;

internal static class KafkaSettingsExtension
{
    internal static ConsumerSettings GetConsumerSettings(string source, string nestedSource, string broker, string consumerName)
    {
        var settingsFromJsonFile = Configuration.Configuration.KafkaSettings?.KafkaBrokers[broker];
        var env = Configuration.Configuration.KafkaSettings?.KafkaBrokers[broker].Env;
        var topicName = GetTopicName(broker, consumerName, env);
        var consumerSettings = new ConsumerSettings
        {
            TopicName = topicName
        };

        if (settingsFromJsonFile?.Consumers is null || !settingsFromJsonFile.Consumers.Any(c => c.Key.Equals(consumerName)))
        {
            if (settingsFromJsonFile?.DefaultConsumer is null)
            {
                consumerSettings.TimeoutForConsume = GetDefaultTimeoutForConsume(source,nestedSource);
                consumerSettings.ConsumerConfig = GetDefaultConsumerConfig(settingsFromJsonFile, source, nestedSource);
                consumerSettings.ConsumerConfig.BootstrapServers = settingsFromJsonFile.BootstrapServer;

                return consumerSettings;
            }

            var copyOfDefaultConsumer = FastDeepCloner.DeepCloner.Clone(settingsFromJsonFile.DefaultConsumer);
            consumerSettings.TimeoutForConsume = copyOfDefaultConsumer.TimeoutForConsume ?? GetDefaultTimeoutForConsume(source, nestedSource);
            consumerSettings.ConsumerConfig = copyOfDefaultConsumer.ConsumerConfig ?? GetDefaultConsumerConfig(settingsFromJsonFile, source, nestedSource);
            consumerSettings.ConsumerConfig.GroupId ??= GetRandomGroupId(source, nestedSource);
            consumerSettings.ConsumerConfig.BootstrapServers = settingsFromJsonFile.BootstrapServer;

            return consumerSettings;
        }

        consumerSettings = settingsFromJsonFile.Consumers.FirstOrDefault(c => c.Key.Equals(consumerName)).Value;
        consumerSettings.TopicName = topicName;
        consumerSettings.TimeoutForConsume ??= GetDefaultTimeoutForConsume(source, nestedSource);

        if (consumerSettings.ConsumerConfig is null)
        {
            consumerSettings.ConsumerConfig = GetDefaultConsumerConfig(settingsFromJsonFile, source, nestedSource);

            return consumerSettings;
        }

        consumerSettings.ConsumerConfig.GroupId ??= GetRandomGroupId(source, nestedSource);
        consumerSettings.ConsumerConfig.BootstrapServers = settingsFromJsonFile.BootstrapServer;

        return consumerSettings;
    }


    private static ConsumerConfig GetDefaultConsumerConfig(BrokerSettings defaultSettings, string source, string nestedSource)
    {
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = defaultSettings.BootstrapServer,
            GroupId = Guid.NewGuid().ToString(),
            AutoOffsetReset = AutoOffsetReset.Latest,
            MessageMaxBytes = 100000000
        };
        Log.Debug(source, nestedSource, "Default ConsumerSettings will be used.", consumerConfig);
        return consumerConfig;
    }

    private static TimeSpan GetDefaultTimeoutForConsume(string source, string nestedSource)
    {
        var newTimeout = TimeSpan.FromSeconds(30);
        Log.Debug(source, nestedSource, $"Time out {newTimeout} sec will be used.");
        return newTimeout;
    }

    private static string GetRandomGroupId(string source, string nestedSource)
    {
        var randomGroupId = Guid.NewGuid().ToString();
        Log.Debug(source, nestedSource, $"random ConsumerConfig.GroupId - \"{randomGroupId}\" will be set.");
        return randomGroupId;
    }

    internal static string GetTopicName(string broker, string consumerName, string env)
    {
        var topicName = Configuration.Configuration
            .KafkaSettings?
            .KafkaBrokers[broker]
            .KafkaTopics.FirstOrDefault(t => t.TopicName.Equals($"{consumerName}-{env}"))?.TopicName;
        return topicName;
    }

    internal static string GetEnv(string broker)
    {
        var env = Configuration.Configuration
            .KafkaSettings?
            .KafkaBrokers[broker]
            .Env;
        return env;
    }
    
    internal static ProducerSettings GetProducerSettings(string source, string nestedSource, string broker, string producerName)
    {
        var settingsFromJsonFile = Configuration.Configuration.KafkaSettings?.KafkaBrokers[broker];
        var env = Configuration.Configuration.KafkaSettings?.KafkaBrokers[broker].Env;
        var topicName = GetTopicName(broker, producerName, env);

        var producerSettings = new ProducerSettings
        {
            TopicName = topicName
        };

        if (settingsFromJsonFile.Producers is null || !settingsFromJsonFile.Producers.Any(p => p.Key.Equals(producerName)))
        {
            if (settingsFromJsonFile.DefaultProducer is not null)
            {
                var copyOfDefaultProducer = FastDeepCloner.DeepCloner.Clone(settingsFromJsonFile.DefaultProducer);
                producerSettings.ProducerConfig = copyOfDefaultProducer.ProducerConfig ?? GetDefaultProducerConfig(source, nestedSource, settingsFromJsonFile);
                producerSettings.ProducerConfig.BootstrapServers = settingsFromJsonFile.BootstrapServer;

                return producerSettings;
            }

            producerSettings.ProducerConfig = GetDefaultProducerConfig(source, nestedSource, settingsFromJsonFile);
            return producerSettings;
        }

        producerSettings = settingsFromJsonFile.Producers.FirstOrDefault(c => c.Key.Equals(producerName)).Value;
        producerSettings.TopicName = topicName;

        if (producerSettings.ProducerConfig is null)
        {
            producerSettings.ProducerConfig = GetDefaultProducerConfig(source, nestedSource, settingsFromJsonFile);

            return producerSettings;
        }

        producerSettings.ProducerConfig.BootstrapServers = settingsFromJsonFile.BootstrapServer;
        return producerSettings;
    }

    private static ProducerConfig GetDefaultProducerConfig(string source, string nestedSource, BrokerSettings settingsFromFile)
    {
        var config = new ProducerConfig
        {
            Partitioner = Partitioner.Murmur2,
            MessageMaxBytes = 100000000,
            MessageTimeoutMs = 30000,
            BootstrapServers = settingsFromFile.BootstrapServer
        };
        Log.Debug(source, nestedSource,"Default ProducerConfig will be used.", config);
        return config;
    }
}