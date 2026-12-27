using RaftKv.Demo;

// RaftKv.Demo          three nodes plus the demo page
// RaftKv.Demo bench    the benchmark in the README
return args.FirstOrDefault() switch
{
    null => await DemoServer.RunAsync(),
    "bench" => await Benchmark.RunAsync(args[1..]),
    _ => Usage(),
};

static int Usage()
{
    Console.Error.WriteLine("Usage: RaftKv.Demo [bench [seconds-per-step] [failovers]]");
    return 2;
}
