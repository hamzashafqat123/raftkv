using System.Diagnostics;
using RaftKv.Simulator;

// Usage: RaftKv.Simulator [--seeds 1000] [--start 1] [--chaos-ms 6000]
// Replay one failing schedule: --start <seed> --seeds 1
var seeds = Option("--seeds", 1000);
var start = Option("--start", 1);
var options = new SimulationOptions { ChaosMs = (int)Option("--chaos-ms", 6000) };

var watch = Stopwatch.StartNew();
long elections = 0, committed = 0, writes = 0, reads = 0, crashes = 0, lost = 0, failures = 0;
for (var seed = start; seed < start + seeds; seed++)
{
    var result = Simulation.Run((ulong)seed, options);
    elections += result.Elections;
    committed += result.Committed;
    writes += result.WritesAcknowledged;
    reads += result.ReadsAnswered;
    crashes += result.Crashes;
    lost += result.MessagesLost;
    if (result.Failure is not null)
    {
        failures++;
        Console.WriteLine($"FAILED {result.Failure}");
        Console.WriteLine($"  replay with: --start {seed} --seeds 1");
    }
    else if (seeds == 1)
    {
        Console.WriteLine($"seed {seed}: {result.Nodes} nodes, digest {result.Digest:x16}");
    }
}

Console.WriteLine($"{seeds} schedules in {watch.Elapsed.TotalSeconds:F1} s, {failures} failed");
Console.WriteLine($"{elections} elections, {crashes} crashes, {lost} messages lost");
Console.WriteLine($"{committed} entries committed, {writes} writes acknowledged, {reads} linearizable reads");
return failures == 0 ? 0 : 1;

long Option(string name, long fallback)
{
    var at = Array.IndexOf(args, name);
    return at >= 0 && at + 1 < args.Length ? long.Parse(args[at + 1]) : fallback;
}
