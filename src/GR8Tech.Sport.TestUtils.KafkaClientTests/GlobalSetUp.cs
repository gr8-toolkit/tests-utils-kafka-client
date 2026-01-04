using Ductus.FluentDocker.Services;
using GR8Tech.Sport.TestUtils.KafkaClientTests.SetUpFixtures;
using NUnit.Framework;

namespace GR8Tech.Sport.TestUtils.KafkaClientTests;


[Category("Integration")]
public class TestBase
{
    internal static string GetNewGuid()
    {
        return Guid.NewGuid().ToString("N");
    }

    internal static int RandomInt(int min = 0, int max = 100)
    {
        return new Random().Next(min, max);
    }
}

[SetUpFixture]
public class GlobalSetUp
{
    private ICompositeService _dockerFixture;

    [OneTimeSetUp]
    public async Task SetUp()
    {
        _dockerFixture = new DockerDependency().Start();
        await Task.Delay(TimeSpan.FromSeconds(5)); //Wait for DockerDependency
        
        TestServices.KafkaConsumers.StartAll();

        await Task.Delay(TimeSpan.FromSeconds(5)); //Wait for assign
    }

    [OneTimeTearDown]
    public void TearDown()
    {
        TestServices.KafkaConsumers?.DisposeAll();
        TestServices.KafkaProducers?.DisposeAll();
        _dockerFixture?.Dispose();
    }
}