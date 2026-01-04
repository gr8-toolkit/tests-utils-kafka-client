using Confluent.Kafka;

namespace GR8Tech.Sport.TestUtils.KafkaClient.Interfaces;

public interface IKafkaProducer<TKey, TValue> : IDisposable
{
    public string TopicName { get; }
    public Task<DeliveryResult<TKey, TValue>> ProduceMessage(Message<TKey, TValue> message);
    public Task<DeliveryResult<TKey, TValue>> ProduceMessage(TKey key, TValue message);
    public Task<DeliveryResult<TKey, TValue>> ProduceMessage(TKey key, TValue message, Headers headers);
    public void Dispose();
}