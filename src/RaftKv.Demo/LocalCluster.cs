using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.NetworkInformation;
using System.Reflection;

namespace RaftKv.Demo;

public sealed record LogLine(long Index, long Term, string Kind, string? Key, string? Value, bool Committed);

public sealed record NodeStatus(
    int NodeId,
    string Role,
    long Term,
    int? VotedFor,
    int? LeaderId,
    long CommitIndex,
    long LastApplied,
    long LastLogIndex,
    int Keys,
    IReadOnlyDictionary<int, long>? MatchIndexes,
    IReadOnlyList<LogLine> Log);

/// <summary>
/// Runs each node as its own operating system process on this machine. Used by the demo page, the benchmark and the
/// integration tests. Stopping a node kills it without warning, like a power cut to the process.
/// </summary>
public sealed class LocalCluster : IDisposable
{
    private readonly Dictionary<int, int> _ports;
    private readonly string _dataRoot;
    private readonly ConcurrentDictionary<int, Process> _processes = new();
    private readonly object _gate = new();
    private readonly HttpClient _http = new(new SocketsHttpHandler
    {
        ConnectTimeout = TimeSpan.FromMilliseconds(500),
        UseProxy = false,
    })
    {
        Timeout = TimeSpan.FromSeconds(2),
    };

    public LocalCluster(string dataRoot, IReadOnlyList<int> ports)
    {
        _dataRoot = Path.GetFullPath(dataRoot);
        _ports = ports.Select((port, i) => (Id: i + 1, port)).ToDictionary(p => p.Id, p => p.port);
    }

    public IEnumerable<int> NodeIds => _ports.Keys;

    public IEnumerable<Uri> Urls => _ports.Keys.Select(UrlOf);

    public Uri UrlOf(int id) => new($"http://127.0.0.1:{_ports[id]}");

    public string DataDirOf(int id) => Path.Combine(_dataRoot, $"node{id}");

    public int? PidOf(int id) => _processes.TryGetValue(id, out var process) && !process.HasExited ? process.Id : null;

    public void StartAll()
    {
        foreach (var id in NodeIds)
        {
            Start(id);
        }
    }

    public void Start(int id)
    {
        lock (_gate)
        {
            if (PidOf(id) is not null)
            {
                return;
            }

            RequireFreePort(_ports[id]);
            Directory.CreateDirectory(DataDirOf(id));
            var process = new Process { StartInfo = StartInfoFor(id) };
            var logPath = Path.Combine(DataDirOf(id), "node.log");
            process.OutputDataReceived += (_, line) => AppendLog(logPath, line.Data);
            process.ErrorDataReceived += (_, line) => AppendLog(logPath, line.Data);
            process.Start();
            process.BeginOutputReadLine();
            process.BeginErrorReadLine();
            _processes[id] = process;
        }
    }

    /// <summary>Kills the process at once. It gets no chance to finish a write or say goodbye.</summary>
    public void Kill(int id)
    {
        lock (_gate)
        {
            if (_processes.TryRemove(id, out var process))
            {
                using (process)
                {
                    process.Kill();
                    process.WaitForExit();
                }
            }
        }
    }

    /// <summary>The node's own view of the cluster, or null if it is not answering.</summary>
    public async Task<NodeStatus?> StatusAsync(int id, int tail = 12, CancellationToken cancellation = default)
    {
        if (PidOf(id) is null)
        {
            return null;
        }

        try
        {
            return await _http.GetFromJsonAsync<NodeStatus>(new Uri(UrlOf(id), $"/status?tail={tail}"), cancellation);
        }
        catch (Exception e) when (e is HttpRequestException or TaskCanceledException or ObjectDisposedException
            && !cancellation.IsCancellationRequested)
        {
            // ObjectDisposedException: .NET 8 can leak it from the socket when a connect attempt times out.
            return null;
        }
    }

    /// <summary>Waits for a node that says it leads a term above <paramref name="afterTerm"/>.</summary>
    public async Task<NodeStatus> WaitForLeaderAsync(TimeSpan timeout, long afterTerm = 0)
    {
        var watch = Stopwatch.StartNew();
        while (watch.Elapsed < timeout)
        {
            var statuses = await Task.WhenAll(NodeIds.Select(id => StatusAsync(id, tail: 0)));
            var leader = statuses.Where(s => s?.Role == "leader" && s.Term > afterTerm).MaxBy(s => s!.Term);
            if (leader is not null)
            {
                return leader;
            }

            await Task.Delay(50);
        }

        throw new TimeoutException($"No leader within {timeout.TotalSeconds:F0} s. See node.log in {_dataRoot}.");
    }

    public void Dispose()
    {
        foreach (var id in NodeIds)
        {
            Kill(id);
        }

        _http.Dispose();
    }

    private static void RequireFreePort(int port)
    {
        var listeners = IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners();
        if (listeners.Any(l => l.Port == port && (l.Address.Equals(IPAddress.Loopback) || l.Address.Equals(IPAddress.Any))))
        {
            throw new InvalidOperationException($"Port {port} is already in use. Stop the program using it and try again.");
        }
    }

    private static void AppendLog(string path, string? line)
    {
        if (line is not null)
        {
            lock (path)
            {
                File.AppendAllText(path, line + Environment.NewLine);
            }
        }
    }

    private ProcessStartInfo StartInfoFor(int id)
    {
        var node = typeof(LocalCluster).Assembly.GetCustomAttributes<AssemblyMetadataAttribute>()
            .Single(a => a.Key == "NodePath").Value!;
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        string[] arguments =
        [
            node,
            $"--contentRoot={Path.GetDirectoryName(node)}",
            $"--Raft:NodeId={id}",
            $"--Raft:Cluster={string.Join(',', NodeIds.Select(n => $"{n}={UrlOf(n).GetLeftPart(UriPartial.Authority)}"))}",
            $"--Raft:DataDir={DataDirOf(id)}",
            $"--Raft:ParentPid={Environment.ProcessId}",
        ];
        foreach (var argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        return start;
    }
}
