using System.Collections.Concurrent;
using System.Diagnostics;
using RaftKv.Client;

namespace RaftKv.Demo;

/// <summary>Measures three real node processes on one machine. Every write is flushed to disk on a majority.</summary>
public static class Benchmark
{
    private static readonly int[] Ports = [8306, 8316, 8326];

    public static async Task<int> RunAsync(string[] args)
    {
        var seconds = args.Length > 0 ? int.Parse(args[0]) : 8;
        var failovers = args.Length > 1 ? int.Parse(args[1]) : 10;
        var data = Path.Combine("data", $"bench-{Environment.ProcessId}");
        try
        {
            using var cluster = new LocalCluster(data, Ports);
            cluster.StartAll();
            await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(30));

            await MeasureAsync(cluster, "warm-up", 8, 3, print: false, (c, i) => c.PutAsync($"warm-{i % 100}", "x"));
            Console.WriteLine("operation  clients  ops/s   p50 ms   p99 ms");
            foreach (var clients in (int[])[1, 8, 32])
            {
                await MeasureAsync(cluster, "write", clients, seconds, print: true, (c, i) => c.PutAsync($"k-{i % 100}", $"value-{i}"));
            }

            foreach (var clients in (int[])[1, 8, 32])
            {
                await MeasureAsync(cluster, "read", clients, seconds, print: true, (c, i) => c.GetAsync($"k-{i % 100}"));
            }

            await MeasureFailoverAsync(cluster, failovers);
            return 0;
        }
        finally
        {
            Directory.Delete(data, recursive: true);
        }
    }

    private static async Task MeasureAsync(
        LocalCluster cluster, string name, int clients, int seconds, bool print, Func<RaftKvClient, int, Task> operation)
    {
        var latencies = new ConcurrentBag<double>();
        var watch = Stopwatch.StartNew();
        await Task.WhenAll(Enumerable.Range(0, clients).Select(async n =>
        {
            using var client = new RaftKvClient(cluster.Urls);
            for (var i = n; watch.Elapsed.TotalSeconds < seconds; i += clients)
            {
                var started = Stopwatch.GetTimestamp();
                await operation(client, i);
                latencies.Add(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
            }
        }));

        if (print)
        {
            var sorted = latencies.Order().ToList();
            Console.WriteLine(
                $"{name,-9}  {clients,7}  {sorted.Count / watch.Elapsed.TotalSeconds,5:F0}  {At(sorted, 0.50),7:F1}  {At(sorted, 0.99),7:F1}");
        }
    }

    /// <summary>Time from killing the leader to the next acknowledged write.</summary>
    private static async Task MeasureFailoverAsync(LocalCluster cluster, int rounds)
    {
        var gaps = new List<double>();
        for (var i = 0; i < rounds; i++)
        {
            using var client = new RaftKvClient(cluster.Urls);
            var leader = (await cluster.WaitForLeaderAsync(TimeSpan.FromSeconds(30))).NodeId;
            await client.PutAsync("failover", $"before {i}");
            cluster.Kill(leader);
            var watch = Stopwatch.StartNew();
            await client.PutAsync("failover", $"after {i}");
            gaps.Add(watch.Elapsed.TotalMilliseconds);
            cluster.Start(leader);
            await Task.Delay(3000);
        }

        gaps.Sort();
        Console.WriteLine($"failover   {rounds} leader kills: min {gaps[0]:F0} ms, median {At(gaps, 0.5):F0} ms, max {gaps[^1]:F0} ms");
    }

    private static double At(List<double> sorted, double quantile) =>
        sorted[Math.Min(sorted.Count - 1, (int)(sorted.Count * quantile))];
}
