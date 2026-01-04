using System.Collections.Concurrent;
using GR8Tech.Sport.TestUtils.KafkaClient.Enums;
using GR8Tech.Sport.TestUtils.KafkaClient.Implementations;
using GR8Tech.Sport.TestUtils.KafkaClientTests.Helpers;
using GR8Tech.Sport.TestUtils.KafkaConsumer.Interfaces;

namespace GR8Tech.Sport.TestUtils.KafkaClientTests.Infrastructure;

public class KafkaConsumers
{
    private readonly ConcurrentBag<object> _consumers = new();
    
    public IKafkaConsumer<string, string> SimpleStringString { get; }
    public IKafkaConsumer<string, SimpleClass> SimpleStringObject { get; }
    public IKafkaConsumer<string, SimpleAvroClass> SimpleStringAvroObject { get; }
    //public IKafkaConsumer<string, SimpleProtobufClass> SimpleStringProtobufObject { get; }

    public KafkaConsumers()
    {
        _consumers.Add(SimpleStringString = new KafkaConsumer<string, string>(
            "simple_string_string",
            keyFormat: FormatTypes.JSON,
            valueFormat: FormatTypes.JSON));
        
        _consumers.Add(SimpleStringObject = new KafkaConsumer<string, SimpleClass>(
            "simple_string_object",
            keyFormat: FormatTypes.JSON,
            valueFormat: FormatTypes.JSON));
        
        _consumers.Add(SimpleStringAvroObject = new KafkaConsumer<string, SimpleAvroClass>(
            "simple_string_avro_object",
            keyFormat: FormatTypes.JSON,
            valueFormat: FormatTypes.Avro));

        //SimpleStringProtobufObject = new KafkaConsumer<string, SimpleProtobufClass>("simple_string_protobuf_object");
    }

    public void StartAll()
    {
        foreach (var consumer in _consumers)
            ((ICanConsume)consumer)?.Assign();
    }

    public void DisposeAll()
    {
        foreach (var consumer in _consumers) 
            ((IDisposable) consumer)?.Dispose();
    }
}