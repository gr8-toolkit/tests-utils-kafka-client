# Kafka-Client

Authors: Mykola Panasiuk, Oleh Remishevskyi, Oleh Kutafin

This is a KafkaClient for integration testing that provides interfaces to interact with KafkaProducer and KafkaConsumer. 
It is designed for Confluent.Kafka version 1.9.2.

This project provides:

## Main interfaces and classes

### ICanConsume

This interface needed for starting Consumers

Method
* `public void Assign()` - assigning on topic and start reading messages.


### IKafkaConsumer

Use this interface to work with Consumer.
You got two classes which which implements this interface:

* **KafkaConsumer<TKey, TValue>**

Methods:

* `public string TopicName { get; };`
* `public ConsumeResult<TKey, TValue>? GetMessage(Func<ConsumeResult<TKey, TValue>, bool> compare);`
* `public List<ConsumeResult<TKey, TValue>> GetMessages(Func<ConsumeResult<TKey, TValue>, bool> compare);`
* `public ConsumeResult<TKey, TValue> WaitAndGetMessage(Func<ConsumeResult<TKey, TValue>, bool> compare, int? retries = null, int? timeBetweenRetriesMs = null);`
* `public List<ConsumeResult<TKey, TValue>> WaitAndGetMessages(Func<ConsumeResult<TKey, TValue>, bool> compare, int? retries = null, int? timeBetweenRetriesMs = null);`
* `public void WaitForMessage(Func<ConsumeResult<TKey, TValue>, bool> compare, int? retries = null, int? timeBetweenRetriesMs = null);`
* `public void WaitAndCheckThatMsgIsNotPresent(Func<ConsumeResult<TKey, TValue>, bool> compare, int retries = 10, int timeBetweenRetriesMs = 1000);`
* `public void RemoveAllMessages();`
* `public void RemoveMessages(Func<ConsumeResult<TKey, TValue>, bool> compare);`
* `public void Dispose();`

### IKafkaProducer

Use this interface to work with Producer.
You got two classes which implements this interface:

* **KafkaProducer<TKey, TValue>**

Methods:

* `public string TopicName { get; }`
* `public Task<DeliveryResult<TKey, TValue>> ProduceMessage(Message<TKey, TValue> message);`
* `public Task<DeliveryResult<TKey, TValue>> ProduceMessage(TKey key, TValue message, Headers headers);`
* `public void Dispose();`

## Configuration

To configure work with KafkaProducer or KafkaConsumer, you have a flexible options test-settings.json.

* You can specify only consumers or only Producers depend on what you need in your tests.
* You can specify default settings for consumer & producers, and skip editing each consumer or producer.
* You can specify only topic names and rest will set to default.

For configuration of polling time use separate section in test-settings.json. 

```json
{
  "KafkaSettings": {
    "PollingSettings": {
      "Retries": 60,
      "TimeBetweenRetriesMs": "1000"
    }
  }
}
```

Full example of KafkaSettings section, if you need to configure everything

```json
{
  "KafkaSettings": {
    "PollingSettings": {
      "Retries": 60,
      "TimeBetweenRetriesMs": "1000"
    },
    "KafkaConnectionTimeOutTimeSpan": "00:01:00",
    "CleanUpTopicSettings": {
      "IsCleanUpEnabled": true,
      "FromMessageCount": 50000
    },
    "KafkaBrokers": {
      "local": {
        "Env": "local",
        "BootstrapServer": "localhost:9092",
        "SchemaRegistryUrl": "http://localhost:8081",
        "KafkaTopics": [
          {
            "TopicName": "simple_string_string-${env}"
          },
          {
            "TopicName": "simple_string_object-${env}"
          },
          {
            "TopicName": "simple_string_avro_object-${env}"
          }
        ]
      }
    }
  }
}
```