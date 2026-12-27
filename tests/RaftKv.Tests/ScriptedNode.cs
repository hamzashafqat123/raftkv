using System.Text;
using RaftKv.Core.Raft;

namespace RaftKv.Tests;

/// <summary>One RaftNode with every dependency under the test's control, and a journal of what it did in order.</summary>
internal sealed class ScriptedNode : IClock, IRandom, IRaftStorage, IRaftTransport, IRaftApplication
{
    private readonly List<LogEntry> _disk;
    private long _term;
    private int? _vote;

    public ScriptedNode(int id = 1, int clusterSize = 3, long term = 0, params long[] logTerms)
    {
        _term = term;
        _disk = [.. logTerms.Select((t, i) => Entry(i + 1, t))];
        Id = id;
        ClusterSize = clusterSize;
        Node = Boot();
    }

    public int Id { get; }

    public int ClusterSize { get; }

    public RaftNode Node { get; private set; }

    public long NowMs { get; set; }

    public List<string> Journal { get; } = [];

    public List<(int To, RaftMessage Message)> Sent { get; } = [];

    public List<LogEntry> Applied { get; } = [];

    public List<long> ReadsReady { get; } = [];

    public int LeadershipLosses { get; private set; }

    public IEnumerable<long> DiskTerms => _disk.Select(e => e.Term);

    public static LogEntry Entry(long index, long term) => new(index, term, Encoding.UTF8.GetBytes($"{index}@{term}"));

    public void Restart()
    {
        Applied.Clear();
        Node = Boot();
    }

    public void Advance(long ms)
    {
        NowMs += ms;
        Node.Tick();
    }

    /// <summary>Lets the election timer run out and grants the votes the node needs.</summary>
    public void WinElection()
    {
        Advance(1000);
        for (var peer = 2; Node.Role == RaftRole.Candidate; peer++)
        {
            Node.Receive(new RequestVoteReply(peer, Node.Term, Granted: true));
        }
    }

    public void Acknowledge(int from, long matchIndex, long round = 0) =>
        Node.Receive(new AppendEntriesReply(from, Node.Term, Node.Term, true, 0, matchIndex, 0, 0, round));

    public T LastSent<T>()
        where T : RaftMessage => Sent.Select(s => s.Message).OfType<T>().Last();

    // ---------------------------------------------------------------- dependencies of the node

    int IRandom.Next(int minInclusive, int maxExclusive) => minInclusive;

    PersistentState IRaftStorage.Load() => new(_term, _vote, [.. _disk]);

    void IRaftStorage.SaveTermAndVote(long term, int? votedFor)
    {
        Journal.Add($"save term {term} vote {votedFor}");
        (_term, _vote) = (term, votedFor);
    }

    void IRaftStorage.WriteEntries(IReadOnlyList<LogEntry> entries)
    {
        Journal.Add($"write {entries[0].Index}..{entries[^1].Index}");
        _disk.RemoveRange((int)entries[0].Index - 1, _disk.Count - (int)entries[0].Index + 1);
        _disk.AddRange(entries);
    }

    void IRaftTransport.Send(int to, RaftMessage message)
    {
        Journal.Add($"send {message.GetType().Name} to {to}");
        Sent.Add((to, message));
    }

    void IRaftApplication.Apply(LogEntry entry) => Applied.Add(entry);

    void IRaftApplication.ReadReady(long readId) => ReadsReady.Add(readId);

    void IRaftApplication.LeadershipLost() => LeadershipLosses++;

    private RaftNode Boot() => new(
        Id,
        Enumerable.Range(1, ClusterSize),
        new RaftOptions { ElectionTimeoutMinMs = 150, ElectionTimeoutMaxMs = 300, HeartbeatIntervalMs = 50 },
        this,
        this,
        this,
        this,
        this);
}
