using RaftKv.Core.Raft;

namespace RaftKv.Node;

/// <summary>Bound from the "Raft" configuration section (appsettings.json, environment variables or arguments).</summary>
public sealed class NodeSettings
{
    public int NodeId { get; set; }

    /// <summary>Every node in the cluster, this one included: "1=http://host:port,2=http://host:port,...".</summary>
    public string Cluster { get; set; } = "";

    /// <summary>Same format as <see cref="Cluster"/>. The addresses clients are redirected to, if they differ.</summary>
    public string PublicUrls { get; set; } = "";

    /// <summary>Address to listen on. Defaults to this node's own cluster address.</summary>
    public string ListenUrl { get; set; } = "";

    public string DataDir { get; set; } = "data";

    public int ElectionTimeoutMinMs { get; set; } = 600;

    public int ElectionTimeoutMaxMs { get; set; } = 1200;

    public int HeartbeatIntervalMs { get; set; } = 100;

    /// <summary>How long a client request may wait for a majority before it gets a 504.</summary>
    public int RequestTimeoutMs { get; set; } = 3000;

    /// <summary>If set, the node exits when this process does, so a crashed launcher leaves nothing behind.</summary>
    public int ParentPid { get; set; }

    public IReadOnlyDictionary<int, Uri> Members { get; private set; } = new Dictionary<int, Uri>();

    public IReadOnlyDictionary<int, Uri> ClientAddresses { get; private set; } = new Dictionary<int, Uri>();

    public RaftOptions RaftOptions => new()
    {
        ElectionTimeoutMinMs = ElectionTimeoutMinMs,
        ElectionTimeoutMaxMs = ElectionTimeoutMaxMs,
        HeartbeatIntervalMs = HeartbeatIntervalMs,
    };

    public static NodeSettings From(IConfiguration configuration)
    {
        var settings = configuration.GetSection("Raft").Get<NodeSettings>() ?? new NodeSettings();
        settings.Members = ParseAddresses(settings.Cluster, "Raft:Cluster");
        settings.ClientAddresses = settings.PublicUrls.Length == 0
            ? settings.Members
            : ParseAddresses(settings.PublicUrls, "Raft:PublicUrls");

        Require(settings.Members.ContainsKey(settings.NodeId), $"Raft:NodeId {settings.NodeId} is not in Raft:Cluster.");
        Require(
            settings.Members.Keys.ToHashSet().SetEquals(settings.ClientAddresses.Keys),
            "Raft:PublicUrls must list the same nodes as Raft:Cluster.");
        Require(settings.HeartbeatIntervalMs > 0, "Raft:HeartbeatIntervalMs must be positive.");
        Require(
            settings.ElectionTimeoutMinMs >= 2 * settings.HeartbeatIntervalMs,
            "Raft:ElectionTimeoutMinMs must be at least twice the heartbeat interval.");
        Require(
            settings.ElectionTimeoutMaxMs > settings.ElectionTimeoutMinMs,
            "Raft:ElectionTimeoutMaxMs must be above the minimum, or elections can tie forever.");
        return settings;
    }

    private static Dictionary<int, Uri> ParseAddresses(string text, string setting)
    {
        var members = new Dictionary<int, Uri>();
        foreach (var part in text.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var pair = part.Split('=', 2);
            Require(
                pair.Length == 2
                    && int.TryParse(pair[0], out var id)
                    && id > 0
                    && Uri.TryCreate(pair[1], UriKind.Absolute, out var url)
                    && url.Scheme == Uri.UriSchemeHttp
                    && members.TryAdd(id, url),
                $"{setting} has a bad entry '{part}'. Expected '1=http://host:port,2=...'.");
        }

        return members;
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }
}
