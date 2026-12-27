using RaftKv.Core.Kv;
using RaftKv.Core.Raft;

namespace RaftKv.Simulator;

public sealed class SafetyViolationException(string property, string detail) : Exception($"{property}: {detail}")
{
    public string Property { get; } = property;
}

/// <summary>
/// Watches the whole cluster from outside and throws as soon as a property from Figure 3 of the paper is broken.
/// It also checks what clients care about: acknowledged writes stay, each write takes effect once, and reads are
/// linearizable. Apart from decoding commands it shares no logic with the code under test.
/// </summary>
public sealed class SafetyChecker(int clusterSize)
{
    private readonly Dictionary<long, int> _leaderOfTerm = [];
    private readonly Dictionary<(long Index, long Term), (long PreviousTerm, byte[] Data)> _everStored = [];
    private readonly List<LogEntry> _committed = [];

    // The term in which each entry became committed. It can be later than the term the entry was created in.
    private readonly List<long> _committedInTerm = [];

    // An independent, deliberately simple model of the store, built from the committed log.
    private readonly HashSet<(string Client, long Request)> _effective = [];
    private readonly Dictionary<string, long> _newestRequest = [];
    private readonly Dictionary<string, List<(long Index, KvRecord? Record)>> _history = [];

    private readonly int _majority = (clusterSize / 2) + 1;

    public long CommittedCount => _committed.Count;

    public int Elections => _leaderOfTerm.Count;

    /// <summary>Election safety and leader completeness, checked at the moment a node wins.</summary>
    public void LeaderElected(RaftNode leader)
    {
        if (!_leaderOfTerm.TryAdd(leader.Term, leader.Id))
        {
            throw new SafetyViolationException(
                "Election safety",
                $"nodes {_leaderOfTerm[leader.Term]} and {leader.Id} both won term {leader.Term}");
        }

        // A slow candidate can win an old term after newer terms have moved on. That is harmless, and the property
        // only speaks about entries committed in earlier terms than the leader's.
        foreach (var entry in _committed.Where(e => _committedInTerm[(int)e.Index - 1] < leader.Term))
        {
            RequireLeaderHas(leader, entry);
        }
    }

    /// <summary>
    /// Log matching. If an (index, term) pair always means the same data and the same previous term, then by induction
    /// two logs that agree at one index agree on everything before it.
    /// </summary>
    public void EntryStored(int node, LogEntry entry, long previousTerm)
    {
        var key = (entry.Index, entry.Term);
        if (!_everStored.TryGetValue(key, out var seen))
        {
            _everStored[key] = (previousTerm, entry.Data);
        }
        else if (seen.PreviousTerm != previousTerm || !seen.Data.AsSpan().SequenceEqual(entry.Data))
        {
            throw new SafetyViolationException(
                "Log matching", $"node {node} stored a different history at index {entry.Index}, term {entry.Term}");
        }
    }

    public void TailRemoved(RaftNode? node, long from)
    {
        if (node is { Role: RaftRole.Leader })
        {
            throw new SafetyViolationException("Leader append-only", $"leader {node.Id} removed its log from index {from}");
        }
    }

    /// <summary>Called when a node's commit index moves. New entries must be on a majority of disks at that instant.</summary>
    public void Committed(RaftNode node, IReadOnlyList<SimDisk> disks, IEnumerable<RaftNode> leaders)
    {
        for (var index = _committed.Count + 1; index <= node.CommitIndex; index++)
        {
            var entry = node.EntryAt(index);
            var copies = disks.Count(d => d.Log.Count >= index && d.Log[index - 1].Term == entry.Term);
            if (copies < _majority)
            {
                throw new SafetyViolationException(
                    "Durability", $"index {index} was committed by node {node.Id} with only {copies} durable copies");
            }

            _committed.Add(entry);
            _committedInTerm.Add(node.Term);
            ApplyToModel(entry);
            foreach (var leader in leaders.Where(l => l.Term > node.Term))
            {
                RequireLeaderHas(leader, entry);
            }
        }
    }

    /// <summary>State machine safety: no two nodes ever apply different entries at the same index.</summary>
    public void Applied(int node, long index, LogEntry entry)
    {
        var expected = _committed[(int)index - 1];
        if (expected.Term != entry.Term || !expected.Data.AsSpan().SequenceEqual(entry.Data))
        {
            throw new SafetyViolationException(
                "State machine safety", $"node {node} applied a different entry at index {index}");
        }
    }

    /// <param name="floor">Highest revision any client had seen when this operation was first sent.</param>
    public void WriteAcknowledged(KvCommand command, KvWriteResult result, long floor)
    {
        if (result.Superseded)
        {
            throw new SafetyViolationException("Exactly once", $"{Name(command)} was ignored but never applied");
        }

        if (result.Revision > _committed.Count
            || _committed[(int)result.Revision - 1].IsNoOp
            || KvCommand.Decode(_committed[(int)result.Revision - 1].Data) != command)
        {
            throw new SafetyViolationException("Durability", $"{Name(command)} was acknowledged but not committed");
        }

        if (result.Revision <= floor)
        {
            throw new SafetyViolationException(
                "Linearizability", $"{Name(command)} took effect at {result.Revision}, before it was sent (floor {floor})");
        }

        var model = ModelAt(command.Key, result.Revision);
        if (command.Operation == KvOperation.Put && model?.Version != result.Version)
        {
            throw new SafetyViolationException(
                "Exactly once", $"{Name(command)} returned version {result.Version}, the model says {model?.Version}");
        }
    }

    public void ReadAnswered(string key, KvReadReply reply, long floor)
    {
        if (reply.ReadAt < floor)
        {
            throw new SafetyViolationException(
                "Linearizability", $"read of {key} reflects index {reply.ReadAt}, but {floor} was already visible");
        }

        var model = ModelAt(key, reply.ReadAt);
        if (reply.Record != model)
        {
            throw new SafetyViolationException(
                "Linearizability", $"read of {key} at {reply.ReadAt} returned {reply.Record}, the model says {model}");
        }
    }

    /// <summary>After recovery, a node must hold every committed entry and the same data as the model.</summary>
    public void Converged(KvServer server)
    {
        var node = server.Raft;
        if (node.CommitIndex != _committed.Count)
        {
            throw new SafetyViolationException(
                "Liveness", $"node {node.Id} stopped at index {node.CommitIndex} of {_committed.Count}");
        }

        foreach (var entry in _committed)
        {
            if (node.EntryAt(entry.Index).Term != entry.Term)
            {
                throw new SafetyViolationException("Durability", $"node {node.Id} lost committed entry {entry.Index}");
            }
        }

        foreach (var key in _history.Keys)
        {
            if (server.Data.Get(key) != ModelAt(key, _committed.Count))
            {
                throw new SafetyViolationException("State machine safety", $"node {node.Id} disagrees on key {key}");
            }
        }
    }

    private static void RequireLeaderHas(RaftNode leader, LogEntry entry)
    {
        if (leader.LastLogIndex < entry.Index || leader.EntryAt(entry.Index).Term != entry.Term)
        {
            throw new SafetyViolationException(
                "Leader completeness",
                $"node {leader.Id} leads term {leader.Term} without committed entry {entry.Index} (term {entry.Term})");
        }
    }

    private void ApplyToModel(LogEntry entry)
    {
        if (entry.IsNoOp)
        {
            return;
        }

        var command = KvCommand.Decode(entry.Data);
        if (!_effective.Add((command.ClientId!, command.RequestId))
            || command.RequestId < _newestRequest.GetValueOrDefault(command.ClientId!))
        {
            return;
        }

        _newestRequest[command.ClientId!] = command.RequestId;
        if (!_history.TryGetValue(command.Key, out var history))
        {
            _history[command.Key] = history = [];
        }

        var previous = history.Count == 0 ? null : history[^1].Record;
        history.Add((entry.Index, command.Operation == KvOperation.Put
            ? new KvRecord(command.Value!, entry.Index, (previous?.Version ?? 0) + 1)
            : null));
    }

    private KvRecord? ModelAt(string key, long index) =>
        _history.TryGetValue(key, out var history)
            ? history.LastOrDefault(h => h.Index <= index).Record
            : null;

    private static string Name(KvCommand c) => $"{c.Operation} {c.Key} ({c.ClientId}#{c.RequestId})";
}
