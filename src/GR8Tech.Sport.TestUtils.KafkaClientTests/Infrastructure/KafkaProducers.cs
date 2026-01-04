 using System.Collections.Concurrent;
 using GR8Tech.Sport.TestUtils.KafkaClient.Enums;
 using GR8Tech.Sport.TestUtils.KafkaClient.Implementations;
 using GR8Tech.Sport.TestUtils.KafkaClient.Interfaces;
 using GR8Tech.Sport.TestUtils.KafkaClientTests.Helpers;

 namespace GR8Tech.Sport.TestUtils.KafkaClientTests.Infrastructure;

public class KafkaProducers
{
    private readonly ConcurrentBag<object> _producers = new ();
    
    public IKafkaProducer<string, string> SimpleStringString { get; }
    public IKafkaProducer<string, SimpleClass> SimpleStringObject { get; }
    public IKafkaProducer<string, SimpleAvroClass> SimpleStringAvroObject { get; }
    //public IKafkaProducer<string, SimpleProtobufClass> SimpleStringProtobufObject { get; }

    public KafkaProducers()
    {
        _producers.Add(SimpleStringString = new KafkaProducer<string, string>(
            "simple_string_string",
            keyFormat: FormatTypes.JSON,
            valueFormat: FormatTypes.JSON));
        
        _producers.Add(SimpleStringObject = new KafkaProducer<string, SimpleClass>(
            "simple_string_object",
            keyFormat: FormatTypes.JSON,
            valueFormat: FormatTypes.JSON));
        
        _producers.Add(SimpleStringAvroObject = new KafkaProducer<string, SimpleAvroClass>(
            "simple_string_avro_object",
            keyFormat: FormatTypes.JSON,
            valueFormat: FormatTypes.Avro));
    }

    public void DisposeAll()
    {
        foreach (var producer in _producers) ((IDisposable) producer)?.Dispose();
    }
}