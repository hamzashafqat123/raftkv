using RaftKv.Core.Kv;
using RaftKv.Core.Raft;

namespace RaftKv.Simulator;

public sealed record SimulationOptions
{
    /// <summary>Virtual time during which faults are injected. Recovery follows.</summary>
    public int ChaosMs { get; init; } = 6000;

    public int Clients { get; init; } = 4;

    public DiskFault DiskFault { get; init; } = DiskFault.None;
}

public sealed record SimulationResult(ulong Seed, int Nodes)
{
    public string? Failure { get; init; }

    public string? BrokenProperty { get; init; }

    public int Elections { get; init; }

    public long Committed { get; init; }

    public int WritesAcknowledged { get; init; }

    public int ReadsAnswered { get; init; }

    public int Crashes { get; init; }

    public int MessagesLost { get; init; }

    /// <summary>Hash of every state change. Two runs of one seed must give the same value.</summary>
    public ulong Digest { get; init; }
}

/// <summary>
/// Runs a whole cluster, its network, its disks and its clients in one thread on virtual time. Every random choice
/// comes from the seed, so a failing schedule can be replayed exactly.
/// </summary>
public sealed class Simulation : IClock
{
    private const int TickMs = 10;
    private const int RecoveryLimitMs = 30_000;

    private readonly PriorityQueue<Action, (long At, long Order)> _events = new();
    private readonly SimulationOptions _options;
    private readonly SeededRandom _random;
    private readonly SafetyChecker _checker;
    private readonly SimNode[] _nodes;
    private readonly SimClient[] _clients;
    private readonly RaftOptions _raftOptions;
    private readonly HashSet<(int From, int To)> _cutLinks = [];
    private readonly int _usualDelay;
    private readonly int _faultGap;

    // The highest log index whose effect any client has seen. Operations sent later may not go back before it.
    private long _visible;

    private long _order;
    private bool _chaos = true;
    private double _lossRate;
    private int _crashes;
    private int _lost;
    private ulong _digest = 14695981039346656037UL;

    private Simulation(ulong seed, SimulationOptions options)
    {
        _options = options;
        _random = new SeededRandom(seed);
        _lossRate = _random.Next(0, 25) / 100.0;
        _usualDelay = _random.Pick([5, 15, 60]);
        _faultGap = _random.Pick([200, 400, 1000]);
        _raftOptions = new RaftOptions
        {
            // A narrow range makes nodes stand for election at the same moment, which is when votes matter most.
            ElectionTimeoutMinMs = 150,
            ElectionTimeoutMaxMs = 150 + _random.Pick([15, 60, 150]),
            HeartbeatIntervalMs = 50,
            MaxEntriesPerAppend = _random.Next(1, 9),
        };

        var size = _random.Chance(0.5) ? 3 : 5;
        _checker = new SafetyChecker(size);
        _nodes = [.. Enumerable.Range(1, size).Select(id => new SimNode(id, new SimDisk(_random.Fork(), options.DiskFault)))];
        _clients = [.. Enumerable.Range(1, options.Clients).Select(i => new SimClient(this, $"c{i}", _random.Fork()))];
    }

    public long NowMs { get; private set; }

    public static SimulationResult Run(ulong seed, SimulationOptions? options = null)
    {
        var simulation = new Simulation(seed, options ?? new SimulationOptions());
        string? failure = null;
        string? property = null;
        try
        {
            simulation.RunToEnd();
        }
        catch (SafetyViolationException e)
        {
            (failure, property) = (e.Message, e.Property);
        }
        catch (RaftSafetyException e)
        {
            (failure, property) = ($"Node self-check: {e.Message}", "Node self-check");
        }

        return new SimulationResult(seed, simulation._nodes.Length)
        {
            Failure = failure is null ? null : $"seed {seed}, t={simulation.NowMs} ms: {failure}",
            BrokenProperty = property,
            Elections = simulation._checker.Elections,
            Committed = simulation._checker.CommittedCount,
            WritesAcknowledged = simulation._clients.Sum(c => c.WritesAcknowledged),
            ReadsAnswered = simulation._clients.Sum(c => c.ReadsAnswered),
            Crashes = simulation._crashes,
            MessagesLost = simulation._lost,
            Digest = simulation._digest,
        };
    }

    // ---------------------------------------------------------------- schedule

    private void RunToEnd()
    {
        foreach (var node in _nodes)
        {
            node.Disk.EntryStored = (entry, previousTerm) => _checker.EntryStored(node.Id, entry, previousTerm);
            node.Disk.TailRemoved = from => _checker.TailRemoved(node.Server?.Raft, from);
            Start(node);
        }

        foreach (var client in _clients)
        {
            After(_random.Next(0, 300), client.NextOperation);
        }

        After(300, InjectFault);
        RunUntil(() => NowMs >= _options.ChaosMs);

        Recover();
        var deadline = NowMs + RecoveryLimitMs;
        RunUntil(() => NowMs >= deadline || HasConverged());

        var stuck = _clients.FirstOrDefault(c => c.IsBusy);
        if (stuck is not null)
        {
            throw new SafetyViolationException("Liveness", $"client {stuck.Id} never got an answer after the network healed");
        }

        foreach (var node in _nodes.Where(n => n.Server is not null))
        {
            _checker.Converged(node.Server!);
        }
    }

    /// <summary>Heals the network, but leaves a random minority dead: what was acknowledged must survive without it.</summary>
    private void Recover()
    {
        _chaos = false;
        _lossRate = 0;
        _cutLinks.Clear();
        var dead = _nodes.OrderBy(_ => _random.Next(0, 1000)).Take(_random.Next(0, (_nodes.Length + 1) / 2)).ToList();
        foreach (var node in _nodes)
        {
            node.PausedUntil = 0;
            node.IsGone = dead.Contains(node);
            if (node.IsGone)
            {
                Crash(node);
            }
            else if (node.Server is null)
            {
                Start(node);
            }
        }
    }

    private bool HasConverged() =>
        _clients.All(c => !c.IsBusy)
        && _nodes.Any(n => n.Server?.Raft.Role == RaftRole.Leader)
        && _nodes.All(n => n.Server is null || n.Server.Raft.CommitIndex == _checker.CommittedCount);

    private void RunUntil(Func<bool> done)
    {
        while (!done() && _events.TryDequeue(out var action, out var key))
        {
            NowMs = key.At;
            action();
        }
    }

    private void After(long delay, Action action) => _events.Enqueue(action, (NowMs + delay, _order++));

    // ---------------------------------------------------------------- nodes

    private void Start(SimNode node)
    {
        node.Incarnation++;
        node.CheckedCommit = 0;
        node.CheckedLeaderTerm = 0;
        node.Server = new KvServer(
            node.Id,
            _nodes.Select(n => n.Id),
            _raftOptions,
            node.Disk,
            new SimTransport(this, node.Id),
            this,
            _random.Fork());
        ScheduleTick(node, node.Incarnation);
    }

    private void ScheduleTick(SimNode node, int incarnation) =>
        After(TickMs + _random.Next(0, 5), () =>
        {
            if (node.Incarnation != incarnation || node.Server is null)
            {
                return;
            }

            if (NowMs >= node.PausedUntil)
            {
                On(node, server => server.Tick());
            }

            ScheduleTick(node, incarnation);
        });

    /// <summary>Lets a node handle one input, turns a disk failure into a crash, then checks every property.</summary>
    private void On(SimNode node, Action<KvServer> input)
    {
        if (node.Server is not { } server)
        {
            return;
        }

        if (NowMs < node.PausedUntil)
        {
            After(node.PausedUntil - NowMs + _random.Next(0, 5), () => On(node, input));
            return;
        }

        try
        {
            input(server);
        }
        catch (SimulatedCrashException)
        {
            // What the node did before the crash still counts: messages it sent are already on the wire.
            Crash(node);
        }

        Check(node, server.Raft);
    }

    private void Check(SimNode node, RaftNode raft)
    {
        if (raft.Role == RaftRole.Leader && node.CheckedLeaderTerm != raft.Term)
        {
            node.CheckedLeaderTerm = raft.Term;
            _checker.LeaderElected(raft);
        }

        if (raft.CommitIndex > node.CheckedCommit)
        {
            var leaders = _nodes.Select(n => n.Server?.Raft).OfType<RaftNode>().Where(r => r.Role == RaftRole.Leader);
            _checker.Committed(raft, [.. _nodes.Select(n => n.Disk)], leaders);
            for (var i = node.CheckedCommit + 1; i <= raft.LastApplied; i++)
            {
                _checker.Applied(node.Id, i, raft.EntryAt(i));
            }

            node.CheckedCommit = raft.CommitIndex;
        }
        else if (raft.CommitIndex < node.CheckedCommit)
        {
            throw new SafetyViolationException("State machine safety", $"node {node.Id} moved its commit index backwards");
        }

        foreach (var value in (long[])[NowMs, node.Id, raft.Term, (long)raft.Role, raft.LastLogIndex, raft.CommitIndex])
        {
            _digest = (_digest ^ (ulong)value) * 1099511628211UL;
        }
    }

    private void Crash(SimNode node)
    {
        if (node.Server is null)
        {
            return;
        }

        _crashes++;
        node.Server = null;
        node.Disk.OnCrash();
        var incarnation = node.Incarnation;
        After(_random.Chance(0.5) ? _random.Next(1, 20) : _random.Next(20, 1500), () =>
        {
            if (node.Server is null && node.Incarnation == incarnation && !node.IsGone)
            {
                Start(node);
            }
        });
    }

    // ---------------------------------------------------------------- faults

    private void InjectFault()
    {
        if (!_chaos)
        {
            return;
        }

        // Leaders are hit more often than chance would, because that is where most of the interesting failures start.
        var leaders = _nodes.Where(n => n.Server?.Raft.Role == RaftRole.Leader).ToList();
        var node = leaders.Count > 0 && _random.Chance(0.4) ? _random.Pick(leaders) : _random.Pick(_nodes);
        switch (_random.Next(0, 12))
        {
            case 0 or 1:
                CutIntoTwoGroups();
                break;
            case 2:
                _cutLinks.Add((node.Id, _random.Pick(_nodes).Id));
                break;
            case 3 or 4 or 5:
                _cutLinks.Clear();
                break;
            case 6:
                Crash(node);
                break;
            case 7 or 8:
                node.Disk.CrashDuringUpcomingWrite();
                break;
            default:
                node.PausedUntil = NowMs + _random.Next(100, 900);
                break;
        }

        After(_random.Next(50, _faultGap), InjectFault);
    }

    private void CutIntoTwoGroups()
    {
        _cutLinks.Clear();
        var side = _nodes.ToDictionary(n => n.Id, _ => _random.Chance(0.5));
        foreach (var from in _nodes)
        {
            foreach (var to in _nodes.Where(to => side[to.Id] != side[from.Id]))
            {
                _cutLinks.Add((from.Id, to.Id));
            }
        }
    }

    // ---------------------------------------------------------------- network

    private void Deliver(int from, int to, RaftMessage message)
    {
        if (_cutLinks.Contains((from, to)) || _random.Chance(_lossRate))
        {
            _lost++;
            return;
        }

        var copies = _chaos && _random.Chance(0.05) ? 2 : 1;
        for (var i = 0; i < copies; i++)
        {
            After(Delay(), () => On(_nodes[to - 1], server => server.Receive(message)));
        }
    }

    /// <summary>Independent delays reorder messages. A few are very late and arrive in a different term.</summary>
    private int Delay() => _chaos && _random.Chance(0.03) ? _random.Next(100, 1500) : _random.Next(1, _usualDelay);

    private void FromClient(int to, Action<KvServer> request)
    {
        if (!_random.Chance(_lossRate))
        {
            After(Delay(), () => On(_nodes[to - 1], request));
        }
    }

    private void ToClient(Action reply)
    {
        if (!_random.Chance(_lossRate))
        {
            After(Delay(), reply);
        }
    }

    private sealed class SimTransport(Simulation simulation, int from) : IRaftTransport
    {
        public void Send(int to, RaftMessage message) => simulation.Deliver(from, to, message);
    }

    private sealed class SimNode(int id, SimDisk disk)
    {
        public int Id { get; } = id;

        public SimDisk Disk { get; } = disk;

        public KvServer? Server { get; set; }

        public int Incarnation { get; set; }

        public long PausedUntil { get; set; }

        public bool IsGone { get; set; }

        public long CheckedCommit { get; set; }

        public long CheckedLeaderTerm { get; set; }
    }

    /// <summary>
    /// Sends one operation at a time and repeats it, with the same request id, until it gets an answer.
    /// </summary>
    private sealed class SimClient(Simulation simulation, string id, SeededRandom random)
    {
        private static readonly string[] Keys = ["a", "b", "c"];

        private long _operation;
        private int _attempt;
        private int _target = 1;
        private long _floor;
        private KvCommand? _write;
        private string _readKey = "";

        public string Id { get; } = id;

        public bool IsBusy { get; private set; }

        public int WritesAcknowledged { get; private set; }

        public int ReadsAnswered { get; private set; }

        public void NextOperation()
        {
            if (!simulation._chaos)
            {
                return;
            }

            IsBusy = true;
            _operation++;
            _attempt = 0;
            _floor = simulation._visible;
            var key = random.Pick(Keys);
            _write = random.Next(0, 10) switch
            {
                < 5 => new KvCommand(KvOperation.Put, key, $"{Id}-{_operation}", Id, _operation),
                5 => new KvCommand(KvOperation.Delete, key, null, Id, _operation),
                _ => null,
            };
            _readKey = key;
            Attempt();
        }

        private void Attempt()
        {
            var operation = _operation;
            var attempt = ++_attempt;
            if (_write is { } command)
            {
                simulation.FromClient(_target, server => server.Write(
                    [new KvWriteRequest(command, reply => simulation.ToClient(() => OnWriteReply(operation, attempt, reply)))]));
            }
            else
            {
                simulation.FromClient(_target, server => server.Read(
                    [new KvReadRequest(_readKey, reply => simulation.ToClient(() => OnReadReply(operation, attempt, reply)))]));
            }

            simulation.After(random.Next(200, 500), () => Retry(operation, attempt, leader: null));
        }

        private void Retry(long operation, int attempt, int? leader)
        {
            if (IsBusy && operation == _operation && attempt == _attempt)
            {
                _target = leader ?? random.Next(1, simulation._nodes.Length + 1);
                Attempt();
            }
        }

        private void OnWriteReply(long operation, int attempt, KvWriteReply reply)
        {
            if (!IsBusy || operation != _operation)
            {
                return;
            }

            if (reply.Status != KvStatus.Ok)
            {
                simulation.After(20, () => Retry(operation, attempt, reply.LeaderId));
                return;
            }

            simulation._checker.WriteAcknowledged(_write!, reply.Result!, _floor);
            WritesAcknowledged++;
            Finish(reply.Result!.Revision);
        }

        private void OnReadReply(long operation, int attempt, KvReadReply reply)
        {
            if (!IsBusy || operation != _operation)
            {
                return;
            }

            if (reply.Status != KvStatus.Ok)
            {
                simulation.After(20, () => Retry(operation, attempt, reply.LeaderId));
                return;
            }

            simulation._checker.ReadAnswered(_readKey, reply, _floor);
            ReadsAnswered++;
            Finish(reply.ReadAt);
        }

        private void Finish(long revision)
        {
            simulation._visible = Math.Max(simulation._visible, revision);
            IsBusy = false;
            simulation.After(random.Next(0, 40), NextOperation);
        }
    }
}
