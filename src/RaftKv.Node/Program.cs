using System.Diagnostics;
using RaftKv.Core.Raft;
using RaftKv.Node;

var builder = WebApplication.CreateBuilder(args);
var settings = NodeSettings.From(builder.Configuration);
builder.WebHost.UseUrls(settings.ListenUrl.Length > 0
    ? settings.ListenUrl
    : settings.Members[settings.NodeId].GetLeftPart(UriPartial.Authority));

builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(3));
builder.Services.AddSingleton(settings);
builder.Services.AddSingleton<IRaftStorage>(_ => new WriteAheadLog(settings.DataDir, settings.NodeId));
builder.Services.AddSingleton<IRaftTransport, HttpRaftTransport>();
builder.Services.AddSingleton<NodeRunner>();
builder.Services.AddHostedService(services => services.GetRequiredService<NodeRunner>());
builder.Services.AddProblemDetails();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options => options.SwaggerDoc("v1", new() { Title = "RaftKV node", Version = "v1" }));

var app = builder.Build();
app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseSwagger();
app.UseSwaggerUI();
app.MapRaftEndpoints();
app.MapKvEndpoints();
app.MapGet("/", () => Results.Redirect("/swagger")).ExcludeFromDescription();

if (settings.ParentPid > 0)
{
    _ = StopWithParentAsync(settings.ParentPid, app.Lifetime);
}

app.Run();
return Environment.ExitCode;

static async Task StopWithParentAsync(int parentPid, IHostApplicationLifetime lifetime)
{
    try
    {
        using var parent = Process.GetProcessById(parentPid);
        await parent.WaitForExitAsync();
    }
    catch (ArgumentException)
    {
        // Already gone.
    }

    lifetime.StopApplication();
}
