using GR8Tech.Sport.TestUtils.KafkaClientTests.Infrastructure;

namespace GR8Tech.Sport.TestUtils.KafkaClientTests;

public static class TestServices
{
    public static KafkaProducers KafkaProducers { get; }
    public static KafkaConsumers KafkaConsumers { get; }

    static TestServices()
    {
        KafkaProducers = new KafkaProducers();
        KafkaConsumers = new KafkaConsumers();
    }
}