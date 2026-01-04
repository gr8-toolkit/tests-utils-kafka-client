using Ductus.FluentDocker.Builders;
using Ductus.FluentDocker.Model.Common;
using Ductus.FluentDocker.Services;

namespace GR8Tech.Sport.TestUtils.KafkaClientTests.SetUpFixtures;

public class DockerDependency : IDisposable
{
    private readonly ICompositeService _dockerCompose;

    public DockerDependency()
    {
        var file = Path.Combine(
            Directory.GetCurrentDirectory(),
            (TemplateString)"docker-compose.yml");

        _dockerCompose = new Builder()
            .UseContainer()
            .UseCompose()
            .FromFile(file)
            .RemoveOrphans()
            .Build();
    }

    public ICompositeService Start()
    {
        return _dockerCompose.Start();
    }
    
    public void Dispose()
    {
        _dockerCompose.Dispose();
    }
}