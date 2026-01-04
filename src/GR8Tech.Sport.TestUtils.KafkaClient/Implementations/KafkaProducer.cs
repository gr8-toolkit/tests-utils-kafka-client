using Confluent.Kafka;
using GR8Tech.Sport.TestUtils.KafkaClient.Extentions;
using GR8Tech.Sport.TestUtils.KafkaClient.Interfaces;
using Serilog;
using static GR8Tech.Sport.TestUtils.KafkaClient.Extentions.KafkaSettingsExtension;
using FormatTypes = GR8Tech.Sport.TestUtils.KafkaClient.Enums.FormatTypes;
using ProducerSettings = GR8Tech.Sport.TestUtils.KafkaClient.Configuration.Settings.ProducerSettings;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Implementations;
 
public class KafkaProducer<TKey,TValue> : IKafkaProducer<TKey, TValue>
{
    public string Name { get; set; }
    private protected IProducer<TKey, TValue> _producer;
    internal ProducerSettings _settings;
    public string TopicName { get; set; }
    
    internal KafkaProducer() { }
    
    public KafkaProducer( 
        string producerName, 
        string kafkaBrokerName = "local",
        FormatTypes keyFormat = FormatTypes.Default, 
        FormatTypes valueFormat = FormatTypes.Default)
    {
        TopicName = GetTopicName(kafkaBrokerName, producerName, GetEnv(kafkaBrokerName));
        Name = $"{nameof(KafkaProducer<TKey,TValue>)}";
        _settings = GetProducerSettings(Name, TopicName, kafkaBrokerName, producerName);
        
        
        var producerBuilder = new ProducerBuilder<TKey, TValue>(_settings.ProducerConfig);
        _producer = producerBuilder
            .SetKeySerializer(keyFormat, kafkaBrokerName)
            .SetValueSerializer(valueFormat, kafkaBrokerName)
            .Build();
    }
    
    public async Task<DeliveryResult<TKey, TValue>> ProduceMessage(Message<TKey, TValue> message)
    {
        return await ProduceMessage(message.Key, message.Value, message.Headers);
    }
    
    public async Task<DeliveryResult<TKey, TValue>> ProduceMessage(TKey key, TValue message)
    {
        return await ProduceMessage(key, message, new Headers());
    }

    public async Task<DeliveryResult<TKey, TValue>> ProduceMessage(TKey key, TValue message, Headers headers)
    {
        DeliveryResult<TKey, TValue> deliveryResult = null;
        var topicName = _settings.TopicName;
        try
        {
            deliveryResult = await _producer.ProduceAsync(
                topicName,
                new Message<TKey, TValue>
                {
                    Key = key,
                    Value = message,
                    Headers = headers
                });
            
           Log.Debug(
               Name, TopicName,
               $"Message with offset - \"{deliveryResult.Offset.Value}\", key - \"{deliveryResult.Message.Key}\" was send.",
                deliveryResult.Value);

        }
        catch (ProduceException<TKey, TValue> e)
        {
            Log.Error(
                Name, TopicName, 
                "Delivery of message with key: " +
                      $"{deliveryResult.Message.Key} and value: " +
                      $"{deliveryResult.Value?.GetType()} was failed due an error", e);
        }

        return deliveryResult;
    }

    public void Dispose() => _producer.Dispose();
    
}