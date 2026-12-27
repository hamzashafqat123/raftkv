using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using RaftKv.Client;
using RaftKv.Demo;

namespace RaftKv.IntegrationTests;

/// <summary>
/// Three real processes, real sockets, real files. A node is stopped by killing its process.
///
/// A slow machine can stall any node long enough to cause an extra election at any moment. So nothing here assumes
/// who leads or how long something takes: tests wait for a condition, and the deadline only ends a run that is stuck.
/// </summary>
public sealed class LeaderFailureTests : IDisposable
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(120);

    private readonly string _dataRoot = Path.Combine(Path.GetTempPath(), $"raftkv-{Guid.NewGuid():N}");
    private readonly LocalCluster _cluster;

    public LeaderFailureTests()
    {
        _cluster = new LocalCluster(_dataRoot, FreePorts(3));
        _cluster.StartAll();
    }

    [Fact]
    public async Task No_acknowledged_write_is_lost_or_applied_twice_when_the_leader_is_killed_mid_write()
    {
        const int Writers = 6;
        const int Kills = 3;
        using var stop = new CancellationTokenSource();
        var acknowledged = new ConcurrentDictionary<int, (int Count, string Value, long Revision)>();
        var watcher = WatchLeadersAsync(stop.Token);

        // Each writer overwrites its own key again and again. The key's version counts how often it was applied.
        var writers = Enumerable.Range(0, Writers).Select(async writer =>
        {
            using var client = NewClient();
            for (var n = 1; !stop.IsCancellationRequested; n++)
            {
                var result = await client.PutAsync($"writer-{writer}", $"value-{n}");
                acknowledged[writer] = (n, $"value-{n}", result.Revision);
            }
        }).ToList();

        for (var kill = 0; kill < Kills; kill++)
        {
            await WaitForProgressAsync(acknowledged, Writers, extraWrites: 20);
            var leader = await _cluster.WaitForLeaderAsync(Patience);
            _cluster.Kill(leader.NodeId);

            // With one node dead, a later term must begin and writes must resume.
            await _cluster.WaitForLeaderAsync(Patience, afterTerm: leader.Term);
            await WaitForProgressAsync(acknowledged, Writers, extraWrites: 5);
            _cluster.Start(leader.NodeId);
        }

        await stop.CancelAsync();
        await Task.WhenAll(writers);
        await watcher;

        using var reader = NewClient();
        for (var writer = 0; writer < Writers; writer++)
        {
            var (count, value, revision) = acknowledged[writer];
            var stored = await reader.GetAsync($"writer-{writer}");
            Assert.NotNull(stored);
            Assert.Equal((value, revision, count), (stored.Value, stored.Revision, stored.Version));
        }

        await AssertLogsAgreeAsync();
    }

    [Fact]
    public async Task A_write_repeated_on_the_next_leader_returns_the_first_answer()
    {
        var first = await PutRawAsync("invoice", "paid", client: "shop", request: 7);
        var oldLeader = await _cluster.WaitForLeaderAsync(Patience);
        _cluster.Kill(oldLeader.NodeId);
        var second = await PutRawAsync("invoice", "paid", client: "shop", request: 7);

        Assert.True(second.Replayed);
        Assert.Equal((first.Revision, first.Version), (second.Revision, second.Version));
    }

    [Fact]
    public async Task Data_survives_when_every_node_is_killed_and_one_log_ends_in_a_torn_record()
    {
        using (var client = NewClient())
        {
            for (var i = 0; i < 20; i++)
            {
                await client.PutAsync($"key-{i}", $"value-{i}");
            }
        }

        foreach (var id in _cluster.NodeIds)
        {
            _cluster.Kill(id);
        }

        await File.AppendAllTextAsync(Path.Combine(_cluster.DataDirOf(1), "raft.wal"), "half a record");
        _cluster.StartAll();

        using var reader = NewClient();
        for (var i = 0; i < 20; i++)
        {
            Assert.Equal($"value-{i}", (await reader.GetAsync($"key-{i}"))?.Value);
        }

        await AssertLogsAgreeAsync();
    }

    [Fact]
    public async Task Without_a_majority_the_last_node_refuses_reads_and_writes_instead_of_guessing()
    {
        await PutRawAsync("balance", "100", client: "bank", request: 1);
        var last = (await _cluster.WaitForLeaderAsync(Patience)).NodeId;
        foreach (var id in _cluster.NodeIds.Where(id => id != last))
        {
            _cluster.Kill(id);
        }

        using var http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false });
        using var read = await http.GetAsync(new Uri(_cluster.UrlOf(last), "/kv/balance"));
        using var write = await http.PutAsJsonAsync(new Uri(_cluster.UrlOf(last), "/kv/balance"), new { value = "0" });

        // A redirect is possible if this node had just lost an election. It points at a dead node, so it is no answer.
        HttpStatusCode[] refusals =
            [HttpStatusCode.ServiceUnavailable, HttpStatusCode.GatewayTimeout, HttpStatusCode.TemporaryRedirect];
        Assert.Contains(read.StatusCode, refusals);
        Assert.Contains(write.StatusCode, refusals);
    }

    [Fact]
    public async Task A_follower_redirects_to_the_leader_and_bad_input_is_rejected()
    {
        using var http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false });
        await UntilAsync("a follower redirects to the node it follows", async () =>
        {
            var statuses = await Task.WhenAll(_cluster.NodeIds.Select(id => _cluster.StatusAsync(id, tail: 0)));
            if (statuses.FirstOrDefault(s => s?.LeaderId is { } l && l != s.NodeId) is not { } follower)
            {
                return false;
            }

            using var response = await http.GetAsync(new Uri(_cluster.UrlOf(follower.NodeId), "/kv/a%20key"));
            return response.StatusCode == HttpStatusCode.TemporaryRedirect
                && response.Headers.Location == new Uri(_cluster.UrlOf(follower.LeaderId!.Value), "/kv/a%20key");
        });

        // Input is checked before leadership, so any node will do.
        const int Any = 1;

        using var slash = await http.GetAsync(new Uri(_cluster.UrlOf(Any), "/kv/a%2Fb"));
        Assert.Equal(HttpStatusCode.BadRequest, slash.StatusCode);

        // Nonsense from the network must be refused, not passed to the consensus code, which would stop the node.
        using var nonsense = await http.PostAsJsonAsync(new Uri(_cluster.UrlOf(Any), "/raft/append-entries"), new { from = 2, term = 1 });
        Assert.Equal(HttpStatusCode.BadRequest, nonsense.StatusCode);
        await UntilAsync("the node still answers", async () => await _cluster.StatusAsync(Any) is not null);

        using var halfAnId = new HttpRequestMessage(HttpMethod.Delete, new Uri(_cluster.UrlOf(Any), "/kv/a"));
        halfAnId.Headers.Add("X-Client-Id", "c");
        using var rejected = await http.SendAsync(halfAnId);
        Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);
        Assert.Equal("application/problem+json", rejected.Content.Headers.ContentType?.MediaType);
    }

    public void Dispose()
    {
        _cluster.Dispose();
        Directory.Delete(_dataRoot, recursive: true);
    }

    /// <summary>
    /// Picks ports below the range that Windows and Linux hand out to outgoing connections. Otherwise a connection
    /// could take a node's port while that node is down, and the node could not come back.
    /// </summary>
    private static int[] FreePorts(int count)
    {
        var ports = new HashSet<int>();
        while (ports.Count < count)
        {
            var port = Random.Shared.Next(20_000, 32_000);
            try
            {
                using var probe = new TcpListener(IPAddress.Loopback, port);
                probe.Start();
                ports.Add(port);
            }
            catch (SocketException)
            {
                // Taken. Try another.
            }
        }

        return [.. ports];
    }

    private static async Task UntilAsync(string condition, Func<Task<bool>> holds)
    {
        var watch = Stopwatch.StartNew();
        while (!await holds())
        {
            Assert.True(watch.Elapsed < Patience, $"Gave up waiting: {condition}.");
            await Task.Delay(50);
        }
    }

    private static async Task WaitForProgressAsync(
        ConcurrentDictionary<int, (int Count, string Value, long Revision)> acknowledged, int writers, int extraWrites)
    {
        var target = Enumerable.Range(0, writers)
            .ToDictionary(w => w, w => acknowledged.GetValueOrDefault(w).Count + extraWrites);
        await UntilAsync(
            "every writer makes progress",
            () => Task.FromResult(target.All(t => acknowledged.GetValueOrDefault(t.Key).Count >= t.Value)));
    }

    private RaftKvClient NewClient() => new(_cluster.Urls) { Deadline = Patience };

    /// <summary>Records who claims to lead each term and fails if two nodes ever claim the same one.</summary>
    private async Task WatchLeadersAsync(CancellationToken stop)
    {
        var leaders = new Dictionary<long, int>();
        while (!stop.IsCancellationRequested)
        {
            foreach (var id in _cluster.NodeIds)
            {
                if (await _cluster.StatusAsync(id, tail: 0) is { Role: "leader" } status)
                {
                    leaders.TryAdd(status.Term, id);
                    Assert.Equal(leaders[status.Term], id);
                }
            }

            await Task.Delay(20, CancellationToken.None);
        }
    }

    /// <summary>Waits until all three nodes have committed the same log, then compares it entry by entry.</summary>
    private async Task AssertLogsAgreeAsync()
    {
        NodeStatus?[] statuses = [];
        await UntilAsync("all nodes have committed the same number of entries", async () =>
        {
            statuses = await Task.WhenAll(_cluster.NodeIds.Select(id => _cluster.StatusAsync(id, tail: 1000)));
            return statuses.All(s => s is not null && s.CommitIndex == s.LastLogIndex)
                && statuses.Select(s => s!.CommitIndex).Distinct().Count() == 1;
        });
        Assert.Equal(statuses[0]!.Log, statuses[1]!.Log);
        Assert.Equal(statuses[0]!.Log, statuses[2]!.Log);
    }

    /// <summary>Sends a fixed request id to whichever node leads, following redirects, until it is answered.</summary>
    private async Task<WriteResult> PutRawAsync(string key, string value, string client, long request)
    {
        using var http = new HttpClient();
        var watch = Stopwatch.StartNew();
        while (watch.Elapsed < Patience)
        {
            foreach (var id in _cluster.NodeIds.Where(id => _cluster.PidOf(id) is not null))
            {
                using var message = new HttpRequestMessage(HttpMethod.Put, new Uri(_cluster.UrlOf(id), $"/kv/{key}"));
                message.Headers.Add("X-Client-Id", client);
                message.Headers.Add("X-Request-Id", request.ToString());
                message.Content = JsonContent.Create(new { value });
                try
                {
                    using var response = await http.SendAsync(message);
                    if (response.IsSuccessStatusCode)
                    {
                        return (await response.Content.ReadFromJsonAsync<WriteResult>())!;
                    }
                }
                catch (HttpRequestException)
                {
                    // Redirected to the node that was just killed. Try the next one.
                }
            }

            await Task.Delay(100);
        }

        throw new TimeoutException("The cluster did not accept the write.");
    }
}
