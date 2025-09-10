using BackgroundServiceSample;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

IHost host = Host.CreateDefaultBuilder(args)
    .ConfigureServices(services =>
    {
        services.AddHostedService<GateBtcWorker>();
    })
    .Build();

await host.RunAsync();