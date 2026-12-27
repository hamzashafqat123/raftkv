namespace RaftKv.Core.Raft;

/// <summary>Monotonic time in milliseconds. Only differences between two readings matter.</summary>
public interface IClock
{
    long NowMs { get; }
}

/// <summary>Source of randomness, used only to spread election timeouts.</summary>
public interface IRandom
{
    int Next(int minInclusive, int maxExclusive);
}

/// <summary>
/// Sends a message to another node. Delivery may fail, repeat, reorder or be late: Raft tolerates all of it.
/// Implementations must return quickly and must not call back into the node that is sending.
/// </summary>
public interface IRaftTransport
{
    void Send(int to, RaftMessage message);
}

/// <summary>
/// Stable storage. Every method must return only once the data would survive a power cut.
/// If a write throws, the node must be discarded and rebuilt from <see cref="Load"/>.
/// </summary>
public interface IRaftStorage
{
    PersistentState Load();

    void SaveTermAndVote(long term, int? votedFor);

    /// <summary>
    /// Writes consecutive entries. If the first index already exists, it and everything after it is replaced.
    /// </summary>
    void WriteEntries(IReadOnlyList<LogEntry> entries);
}

/// <summary>What the consensus module tells the application built on top of it.</summary>
public interface IRaftApplication
{
    /// <summary>Called once per index per process lifetime, in index order, only for committed entries.</summary>
    void Apply(LogEntry entry);

    /// <summary>The read registered under this id may now be answered from local state.</summary>
    void ReadReady(long readId);

    /// <summary>This node stopped being leader. Outstanding reads are void; outstanding writes have an unknown outcome.</summary>
    void LeadershipLost();
}

/// <summary>One slot of the replicated log. Empty data marks the no-op a leader writes when its term starts.</summary>
public sealed record LogEntry(long Index, long Term, byte[] Data)
{
    public bool IsNoOp => Data.Length == 0;
}

/// <summary>The state Figure 2 of the paper lists as persistent on all servers.</summary>
public sealed record PersistentState(long Term, int? VotedFor, IReadOnlyList<LogEntry> Entries)
{
    public static PersistentState Empty { get; } = new(0, null, []);
}

public enum RaftRole
{
    Follower,
    Candidate,
    Leader,
}

public sealed record RaftOptions
{
    /// <summary>A follower waits a random time in [Min, Max) without hearing from a leader before it stands for election.</summary>
    public int ElectionTimeoutMinMs { get; init; } = 600;

    public int ElectionTimeoutMaxMs { get; init; } = 1200;

    public int HeartbeatIntervalMs { get; init; } = 100;

    public int MaxEntriesPerAppend { get; init; } = 256;

    public int MaxBytesPerAppend { get; init; } = 1024 * 1024;
}

/// <summary>Thrown when an internal check fails that Raft proves can never fail. The node must stop, not carry on.</summary>
public sealed class RaftSafetyException(string message) : Exception(message);
