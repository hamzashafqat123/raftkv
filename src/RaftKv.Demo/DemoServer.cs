using System.Reflection;
using RaftKv.Client;

namespace RaftKv.Demo;

public sealed record PutBody(string Value);

/// <summary>Starts three nodes and a small control page. It listens on the loopback address only.</summary>
public static class DemoServer
{
    private const string PageUrl = "http://127.0.0.1:8236";
    private static readonly int[] NodePorts = [8206, 8216, 8226];

    public static async Task<int> RunAsync()
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { ContentRootPath = AppContext.BaseDirectory });
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.WebHost.UseUrls(PageUrl);
        await using var app = builder.Build();

        using var cluster = new LocalCluster(Path.Combine("data", "demo"), NodePorts);
        using var client = new RaftKvClient(cluster.Urls) { Deadline = TimeSpan.FromSeconds(5) };
        MapPage(app, cluster, client);

        try
        {
            cluster.StartAll();
        }
        catch (InvalidOperationException e)
        {
            Console.Error.WriteLine(e.Message);
            return 1;
        }

        await SeedAsync(cluster, client);
        await app.StartAsync();
        Console.WriteLine($"Demo page:  {PageUrl}");
        foreach (var url in cluster.Urls)
        {
            Console.WriteLine($"Node API:   {url}swagger");
        }

        Console.WriteLine("Press Ctrl+C to stop everything.");
        await app.WaitForShutdownAsync();
        return 0;
    }

    private static async Task SeedAsync(LocalCluster cluster, RaftKvClient client)
    {
        await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(30));
        if (await client.GetAsync("city:lahore") is null)
        {
            await client.PutAsync("city:lahore", "31.5204, 74.3587");
            await client.PutAsync("city:karachi", "24.8607, 67.0011");
            await client.PutAsync("feature:dark-mode", "off");
            await client.PutAsync("feature:dark-mode", "on");
        }
    }

    private static void MapPage(WebApplication app, LocalCluster cluster, RaftKvClient client)
    {
        app.MapGet("/", () => Results.Stream(
            Assembly.GetExecutingAssembly().GetManifestResourceStream("index.html")!, "text/html; charset=utf-8"));

        app.MapGet("/api/cluster", async (CancellationToken cancellation) =>
            await Task.WhenAll(cluster.NodeIds.Select(async id => new
            {
                Id = id,
                Url = cluster.UrlOf(id),
                Pid = cluster.PidOf(id),
                Status = await cluster.StatusAsync(id, tail: 8, cancellation),
            })));

        app.MapPost("/api/nodes/{id:int:range(1,3)}/stop", (int id) => cluster.Kill(id));
        app.MapPost("/api/nodes/{id:int:range(1,3)}/start", (int id) => cluster.Start(id));

        app.MapGet("/api/kv/{key}", (string key, CancellationToken cancellation) =>
            AnswerAsync(async () => await client.GetAsync(key, cancellation) is { } found ? Results.Ok(found) : Results.NotFound()));
        app.MapPut("/api/kv/{key}", (string key, PutBody body, CancellationToken cancellation) =>
            AnswerAsync(async () => Results.Ok(await client.PutAsync(key, body.Value, cancellation))));
    }

    private static async Task<IResult> AnswerAsync(Func<Task<IResult>> action)
    {
        try
        {
            return await action();
        }
        catch (TimeoutException)
        {
            return Results.Problem("No majority is available, so the cluster refuses to answer.", statusCode: 503);
        }
        catch (HttpRequestException e)
        {
            return Results.Problem(e.Message, statusCode: (int?)e.StatusCode ?? 502);
        }
    }
}
