using System.Collections.Concurrent;
using Confluent.Kafka;
using GR8Tech.Sport.TestUtils.KafkaClient.Extentions;
using GR8Tech.Sport.TestUtils.KafkaConsumer.Interfaces;
using Serilog;
using Microsoft.Extensions.Configuration;
using Polly;
using Polly.Retry;
using static GR8Tech.Sport.TestUtils.KafkaClient.Extentions.KafkaSettingsExtension;
using ConsumerSettings = GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings.ConsumerSettings;
using FormatTypes = GR8Tech.Sport.TestUtils.KafkaClient.Enums.FormatTypes;
using PollingSettings = GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings.PollingSettings;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Implementations;

public class KafkaConsumer<TKey, TValue> : IKafkaConsumer<TKey, TValue>
{
    public string Name { get; set; }
    public ConcurrentQueue<ConsumeResult<TKey, TValue>> _consumedMessages { get; private set; }
    internal IConsumer<TKey, TValue> _consumer;
    internal ConsumerSettings? _settings;
    private readonly ConcurrentDictionary<string, Func<ConsumeResult<TKey, TValue>, bool>> _filters = new();
    private readonly object _lockObject = new();
    public string TopicName { get; protected init; }
    public static PollingSettings? _pollingSettings { get; private set; }

    internal KafkaConsumer()
    {
    }

    public KafkaConsumer(
        string consumerName,
        string kafkaBrokerName = "local",
        FormatTypes keyFormat = FormatTypes.Default,
        FormatTypes valueFormat = FormatTypes.Default)
    {
        _consumedMessages = new();
        _pollingSettings = Configuration.Configuration.Configurations.GetSection("PollingSettings")
                               .Get<PollingSettings>() ?? new PollingSettings { Retries = 60, TimeBetweenRetriesMs = 1000 };
        
        TopicName = GetTopicName(kafkaBrokerName, consumerName, GetEnv(kafkaBrokerName));
        Name = $"{nameof(KafkaConsumer<TKey, TValue>)}";
        _settings = GetConsumerSettings(Name, TopicName, kafkaBrokerName, consumerName);

        var consumerBuilder = new ConsumerBuilder<TKey, TValue>(_settings.ConsumerConfig);

        _consumer = consumerBuilder
            .SetKeyDeserializer(keyFormat, kafkaBrokerName)
            .SetValueDeserializer(valueFormat, kafkaBrokerName)
            .Build();
        
        _filters.AddOrUpdate("default", _ => true, (_, _) => _ => true);
    }

    public void Assign()
    {
        _consumer.Assign(GetTopicPartitionOffset());
        WaitForSubscription();
        Task.Run(ConsumeMessages);
    }
    
    public void AddFilter(string key, Func<ConsumeResult<TKey, TValue>, bool> filter)
    {
        if (_filters.ContainsKey("default"))
            _filters.TryRemove("default", out _);
            
        _filters.AddOrUpdate(key, _ => filter, (_, _) => filter);
    }
    
    public void RemoveFilter(string key)
    {
        if (_filters.ContainsKey(key))
            _filters.TryRemove(key, out _);
    }

    public ConsumeResult<TKey, TValue>? GetMessage(Func<ConsumeResult<TKey, TValue>, bool> compare)
    {
        return _consumedMessages.FirstOrDefault(compare);
    }

    public List<ConsumeResult<TKey, TValue>> GetMessages(Func<ConsumeResult<TKey, TValue>, bool> compare)
    {
        return _consumedMessages.ToList().FindAll(m => compare(m));
    }

    public ConsumeResult<TKey, TValue> WaitAndGetMessage(Func<ConsumeResult<TKey, TValue>, bool> compare,
        int? retries = null, int? timeBetweenRetriesMs = null)
    {
        var policy = PolicyProvider(retries, timeBetweenRetriesMs);
        var result = new ConsumeResult<TKey, TValue>();

        policy.Execute(() =>
        {
            if (_consumedMessages.IsEmpty)
            {
                throw new Exception($"[Consumer] [{TopicName}] No messages in kafka topic found");
            }

            if (_consumedMessages.All(x => !compare(x)))
            {
                throw new Exception($"[Consumer] [{TopicName}] Entities are different. Among messages no matches." +
                                    $"\nCount: {_consumedMessages.Count}");
            }

            result = _consumedMessages.FirstOrDefault(compare);
        });

        return result;
    }

    public List<ConsumeResult<TKey, TValue>> WaitAndGetMessages(Func<ConsumeResult<TKey, TValue>, bool> compare,
        int? retries = null, int? timeBetweenRetriesMs = null)
    {
        var policy = PolicyProvider(retries, timeBetweenRetriesMs);
        
        var result = new List<ConsumeResult<TKey, TValue>>();

        policy.Execute(() =>
        {
            if (_consumedMessages.IsEmpty)
            {
                throw new Exception($"[Consumer] [{TopicName}] No messages in kafka topic found");
            }

            if (_consumedMessages.All(x => !compare(x)))
            {
                throw new Exception($" [Consumer] [{TopicName}] Entities are different. Among messages no matches." +
                                    $"\nCount: {_consumedMessages.Count}");
            }

            result = _consumedMessages
                .Select(m => m)
                .Where(compare)
                .ToList();
        });

        return result;
    }

    public void WaitAndCheckThatMsgIsNotPresent(
        Func<ConsumeResult<TKey, TValue>, bool> compare,
        int retries = 10,
        int timeBetweenRetriesMs = 1000)
    {
        var policy = PolicyProvider(retries, timeBetweenRetriesMs);
            
        var result = policy.ExecuteAndCapture(() =>
            {
                var msg = _consumedMessages.Where(compare).Select(m => m).ToList();

                if (msg.Count == 0)
                {
                    throw new Exception($"[Consumer] [{TopicName}] There is no messages matching to the functions." +
                                        $"\nWaited for object to be present - {retries * timeBetweenRetriesMs} ms." +
                                        $"\nRe-checked Received messages {retries} times."
                                        + TopicName);
                }

                return msg;
            });

        if (result.Result == null)
        {
            Log.Information($"[Consumer] [{TopicName}] {result.FinalException.Message}");
        }

        if (result.Result is { Count: > 0 })
            throw new Exception($"[Consumer] [{TopicName}] {result.GetType().Name} was present in received massages");
    }

    public void RemoveAllMessages()
    {
        _consumedMessages.Clear();
    }

    public void RemoveMessages(Func<ConsumeResult<TKey, TValue>, bool> compare)
    {
        lock (_lockObject)
        {
            var entriesToSave = _consumedMessages.ToList().FindAll(x => !compare(x));
            _consumedMessages.Clear();

            foreach (var entry in entriesToSave)
                _consumedMessages.Enqueue(entry);
        }
    }

    public void Dispose()
    {
        _consumer.Dispose();
        _consumedMessages = null;
    }

    private void WaitForSubscription()
    {
        var policy = PolicyProvider(null, null);
        
        policy.Execute(() =>
        {
            if (_consumer.Assignment.Count == 0)
            {
                throw new Exception($"[Consumer] [{TopicName}] Consumer assignment for the topic, NOT done for all the partitions");
            }
        });
    }

    private void ConsumeMessages()
    {
        while (true)
        {
            var consumeResult = new ConsumeResult<TKey, TValue>();
            try
            {
                consumeResult = _consumer.Consume((TimeSpan)_settings.TimeoutForConsume);
            }
            catch (ConsumeException e)
            {
                Log.Error(Name, TopicName,
                    $"While consuming the error occured:\n{e.Error.Reason}", e);
            }
            catch (Exception e)
            {
                throw new Exception($"{Name},  {TopicName}, Consuming stopped due to the error.", e);
            }

            if (consumeResult is null) continue;

            foreach (var filter in _filters)
            {
                if (filter.Value(consumeResult))
                {
                    lock (_lockObject) 
                        _consumedMessages.Enqueue(consumeResult);

                    break;
                }
            }

            if (Configuration.Configuration.KafkaSettings.CleanUpTopicSettings.IsCleanUpEnabled &&
                _consumedMessages.Count > Configuration.Configuration.KafkaSettings.CleanUpTopicSettings.FromMessageCount)
            {
                _consumedMessages.TryDequeue(out _);
            }

            Log.Debug(Name, TopicName,
                $"Message with offset - \"{consumeResult.Offset.Value}\", key - \"{consumeResult.Message.Key}\"",
                consumeResult.Message.Value);
        }
    }

    private IEnumerable<TopicPartitionOffset> GetTopicPartitionOffset()
    {
        var config = new AdminClientConfig
        {
            BootstrapServers = _settings.ConsumerConfig.BootstrapServers
        };

        var adminClient = new AdminClientBuilder(config).Build();

        var partitionMetadata = adminClient
            .GetMetadata(TopicName, Configuration.Configuration.KafkaSettings.KafkaConnectionTimeOutTimeSpan)
            .Topics
            .FirstOrDefault(t => t.Topic == TopicName)?
            .Partitions;

        if (partitionMetadata is null || partitionMetadata.Count == 0)
        {
            throw new Exception($"{Name},  {TopicName}, Some thing got wrong, no metadata for this topic is presented.");
        }

        var offset = Offset.Beginning;

        if (_settings.ConsumerConfig.AutoOffsetReset == AutoOffsetReset.Latest)
            offset = Offset.End;

        var topicPartitionOffsets = new List<TopicPartitionOffset>();
        topicPartitionOffsets
            .AddRange(partitionMetadata
                .Select(metadata =>
                    new TopicPartitionOffset(TopicName, new Partition(metadata.PartitionId), offset)));

        return topicPartitionOffsets;
    }
    
    public void WaitForMessage(Func<ConsumeResult<TKey, TValue>, bool> compare, 
        int? retries = null, int? timeBetweenRetriesMs = null)
    {
        var policy = PolicyProvider(retries, timeBetweenRetriesMs);

        policy.Execute(() =>
        {
            if (_consumedMessages == null) throw new Exception("_consumedMessages is null");
            if (_consumedMessages.Count == 0)
                throw new Exception($"[Consumer] [{TopicName}] No messages in kafka topic found");

            if (_consumedMessages.All(x => !compare(x)))
                throw new Exception($"[Consumer] [{TopicName}] Entities are different. Among messages no matches." +
                                    $"\nCount: {_consumedMessages.Count}");
        });
    }
    
    private static RetryPolicy PolicyProvider(int? retries, int? timeBetweenRetriesMs)
    {
        var policy = Policy
            .Handle<Exception>()
            .WaitAndRetry(
                retries ?? _pollingSettings.Retries, i
                    => TimeSpan.FromMilliseconds(timeBetweenRetriesMs ?? _pollingSettings.TimeBetweenRetriesMs));

        return policy;
    }
}