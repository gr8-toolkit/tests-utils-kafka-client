using FluentAssertions;
using FluentAssertions.Execution;
using GR8Tech.Sport.TestUtils.KafkaClientTests.Helpers;
using NUnit.Framework;

namespace GR8Tech.Sport.TestUtils.KafkaClientTests.Tests;

public class ConsumerTests : TestBase
{
    [Test]
    public async Task Consume_string_string_message()
    {
        // Arrange
        var key = GetNewGuid();
        var value = GetNewGuid();

        // Act  
        var responseOnProduce = await TestServices.KafkaProducers.SimpleStringString.ProduceMessage(key, value);

        var result = TestServices.KafkaConsumers.SimpleStringString.WaitAndGetMessages(
            x => x.Message.Key == key, 15, 1000).LastOrDefault();

        // Assert
        using (new AssertionScope())
        {
            result.Should().NotBeNull();
            result!.Message.Key.Should().Be(key);
            result!.Message.Value.Should().BeEquivalentTo(value);
            responseOnProduce.Should().NotBeNull();
        }
    }

    [Test]
    public async Task Consume_string_object_message()
    {
        // Arrange
        var key1 = GetNewGuid();
        var key2 = GetNewGuid();
        var value1 = new SimpleClass
        {
            Id = RandomInt(),
            Name = GetNewGuid()
        };
        var value2 = new SimpleClass
        {
            Id = RandomInt(),
            Name = GetNewGuid()
        };

        // Act  
        var responseOnProduce1 = await TestServices.KafkaProducers.SimpleStringObject.ProduceMessage(key1, value1);
        var responseOnProduce2 = await TestServices.KafkaProducers.SimpleStringObject.ProduceMessage(key2, value2);

        var result = TestServices.KafkaConsumers.SimpleStringObject.WaitAndGetMessage(
            x => x.Message.Key == key1);

        // Assert
        using (new AssertionScope())
        {
            result.Should().NotBeNull();
            result!.Message.Key.Should().Be(key1);
            result!.Message.Value.Should().BeEquivalentTo(value1);
            responseOnProduce1.Should().NotBeNull();
            responseOnProduce2.Should().NotBeNull();
        }
    }
    
    [Test]
    public async Task Consume_string_avro_object_message()
    {
        // Arrange
        var key = GetNewGuid();
        var value = new SimpleAvroClass()
        {
            Id = RandomInt(),
            Name = GetNewGuid()
        };

        //Act
        var responseOnProduce =  await TestServices.KafkaProducers.SimpleStringAvroObject.ProduceMessage(key, value);
        var result = TestServices.KafkaConsumers.SimpleStringAvroObject.WaitAndGetMessage(
            x => x.Message.Key == key);

        // Assert
        using (new AssertionScope())
        {
            result.Should().NotBeNull();
            result!.Message.Key.Should().Be(key);
            result!.Message.Value.Should().BeEquivalentTo(value);
            responseOnProduce.Should().NotBeNull();
        }
    }
    
    [Test]
    public void Wait_for_no_message()
    {
        // Assert
        TestServices.KafkaConsumers.SimpleStringString.WaitAndCheckThatMsgIsNotPresent(
            x => x.Message.Key == GetNewGuid(), 3);
    }
}