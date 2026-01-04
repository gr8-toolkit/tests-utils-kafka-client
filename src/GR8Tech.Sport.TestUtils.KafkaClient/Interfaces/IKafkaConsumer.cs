using Confluent.Kafka;

namespace GR8Tech.Sport.TestUtils.KafkaConsumer.Interfaces;

public interface IKafkaConsumer<TKey, TValue> : ICanConsume, IDisposable
{
    public string TopicName { get; }

    /// <summary>
    /// Gets a List&lt;ConsumeResult&lt;TKey, TValue&gt;&gt;.
    /// </summary>
    /// <param name="compare">Lambda function to find needed messages in collection.</param>
    /// <returns>Returns a ConsumeResult, List&lt;ConsumeResult&lt;TKey, TValue&gt;&gt;, matching lambda expression condition.</returns>
    public ConsumeResult<TKey, TValue>? GetMessage(Func<ConsumeResult<TKey, TValue>, bool> compare);

    /// <summary>
    /// Gets a List&lt;ConsumeResult&lt;TKey, TValue&gt;&gt;.
    /// </summary>
    /// <param name="compare">Lambda function to find needed messages in collection.</param>
    /// <returns>Returns a list of ConsumeResults, List&lt;ConsumeResult&lt;TKey, TValue&gt;&gt;, matching lambda expression condition.</returns>
    public List<ConsumeResult<TKey, TValue>> GetMessages(Func<ConsumeResult<TKey, TValue>, bool> compare);

    /// <summary>
    /// Waits for specific message to be present in collection.
    /// </summary>
    /// <param name="compare">Lambda function to find needed message in collection.</param>
    /// <returns>Returns a ConsumeResult, List<ConsumeResult<TKey, TValue>>, matching lambda expression condition.</returns>
    public ConsumeResult<TKey, TValue> WaitAndGetMessage(Func<ConsumeResult<TKey, TValue>, bool> compare, 
        int? retries = null, int? timeBetweenRetriesMs = null);

    /// <summary>
    /// Waits for specific message to be present in collection.
    /// </summary>
    /// <param name="compare">Lambda function to find needed message in collection.</param>
    /// <returns>Returns a list of ConsumeResults, List<ConsumeResult<TKey, TValue>>, matching lambda expression condition.</returns>
    public List<ConsumeResult<TKey, TValue>> WaitAndGetMessages(Func<ConsumeResult<TKey, TValue>, bool> compare, 
        int? retries = null, int? timeBetweenRetriesMs = null);

    /// <summary>
    /// Waits for message to appears in collection.
    /// </summary>
    /// <param name="compare">Lambda function to find needed message in collection.</param>
    public void WaitForMessage(Func<ConsumeResult<TKey, TValue>, bool> compare, 
        int? retries = null, int? timeBetweenRetriesMs = null);

    /// <summary>
    /// 
    /// </summary>
    /// <param name="compare">Lambda function to find needed message in collection.</param>
    /// <returns></returns>
    public void WaitAndCheckThatMsgIsNotPresent(
        Func<ConsumeResult<TKey, TValue>, bool> compare,
        int retries = 10,
        int timeBetweenRetriesMs = 1000);

    /// <summary>
    /// Method removes all messages from collection.
    /// </summary>
    public void RemoveAllMessages();

    /// <summary>
    /// Method removes messages which are matching to all lambda expressions.
    /// </summary>
    /// <param name="functions">Array of lambda expressions</param>
    public void RemoveMessages(Func<ConsumeResult<TKey, TValue>, bool> compare);

    public void Dispose();
}