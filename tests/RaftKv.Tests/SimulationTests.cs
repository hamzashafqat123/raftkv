using RaftKv.Simulator;
using Xunit.Abstractions;

namespace RaftKv.Tests;

/// <summary>
/// Random schedules of loss, delay, duplication, partitions, pauses and crashes, checked against the safety
/// properties after every step. A failure message starts with the seed that reproduces it.
/// </summary>
public sealed class SimulationTests(ITestOutputHelper output)
{
    private const int SeedsPerBatch = 250;

    [Theory]
    [InlineData(1)]
    [InlineData(251)]
    [InlineData(501)]
    [InlineData(751)]
    public void Safety_holds_under_random_faults(int firstSeed)
    {
        var results = Seeds(firstSeed, SeedsPerBatch).Select(seed => Simulation.Run(seed)).ToList();

        var failures = results.Where(r => r.Failure is not null).Select(r => r.Failure!).ToList();
        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));

        // A run in which nothing happened would prove nothing.
        output.WriteLine($"{results.Sum(r => r.Elections)} elections, {results.Sum(r => r.WritesAcknowledged)} writes");
        Assert.True(results.Average(r => r.Elections) > 2);
        Assert.True(results.Average(r => r.Crashes) > 2);
        Assert.True(results.Average(r => r.WritesAcknowledged) > 10);
        Assert.True(results.Average(r => r.ReadsAnswered) > 10);
    }

    [Fact]
    public void The_same_seed_replays_the_same_schedule()
    {
        foreach (var seed in Seeds(1, 20))
        {
            Assert.Equal(Simulation.Run(seed), Simulation.Run(seed));
        }
    }

    // The next two tests check the checker: a promise is broken on purpose and it has to notice.

    [Fact]
    public void Forgetting_a_vote_is_caught_as_two_leaders_in_one_term() =>
        AssertCaught(DiskFault.ForgetsVoteOnCrash, "Election safety");

    [Fact]
    public void Acknowledging_before_flushing_is_caught_as_lost_data() =>
        AssertCaught(DiskFault.LosesTailOnCrash, "Leader completeness");

    private static IEnumerable<ulong> Seeds(int first, int count) => Enumerable.Range(first, count).Select(s => (ulong)s);

    private void AssertCaught(DiskFault fault, string property)
    {
        var caught = Seeds(1, 1000)
            .Select(seed => Simulation.Run(seed, new SimulationOptions { DiskFault = fault }))
            .FirstOrDefault(result => result.BrokenProperty == property);
        Assert.NotNull(caught);
        output.WriteLine(caught.Failure);
    }
}
