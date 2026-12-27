using RaftKv.Core.Raft;

namespace RaftKv.Core.Kv;

public enum KvStatus
{
    Ok,

    /// <summary>Nothing was logged here. Safe to send to the leader.</summary>
    NotLeader,

    /// <summary>The entry was logged but this node lost leadership first. It may or may not commit.</summary>
    OutcomeUnknown,
}

public sealed record KvWriteReply(KvStatus Status, KvWriteResult? Result, int? LeaderId);

/// <param name="ReadAt">Log index the answer reflects.</param>
public sealed record KvReadReply(KvStatus Status, KvRecord? Record, long ReadAt, int? LeaderId);

public sealed record KvWriteRequest(KvCommand Command, Action<KvWriteReply> Reply);

public sealed record KvReadRequest(string Key, Action<KvReadReply> Reply);

/// <summary>
/// Joins the consensus module to the key-value data and matches committed entries to waiting clients. Still pure and
/// single-threaded, so the simulator runs exactly the code the real node runs.
/// </summary>
public sealed class KvServer : IRaftApplication
{
    private readonly Dictionary<long, WaitingWrite> _writes = [];
    private readonly Dictionary<long, KvReadRequest> _reads = [];
    private long _nextReadId;

    public KvServer(
        int id,
        IEnumerable<int> clusterIds,
        RaftOptions options,
        IRaftStorage storage,
        IRaftTransport transport,
        IClock clock,
        IRandom random)
    {
        Raft = new RaftNode(id, clusterIds, options, storage, transport, clock, random, this);
    }

    public RaftNode Raft { get; }

    public KvStateMachine Data { get; } = new();

    public void Tick() => Raft.Tick();

    public void Receive(RaftMessage message) => Raft.Receive(message);

    /// <summary>Logs all the writes with one disk flush. Each is answered once it is committed and applied.</summary>
    public void Write(IReadOnlyList<KvWriteRequest> requests)
    {
        if (requests.Count == 0)
        {
            return;
        }

        var first = Raft.Propose([.. requests.Select(r => r.Command.Encode())]);
        if (first is null)
        {
            foreach (var request in requests)
            {
                request.Reply(new KvWriteReply(KvStatus.NotLeader, null, Raft.LeaderId));
            }

            return;
        }

        for (var i = 0; i < requests.Count; i++)
        {
            _writes[first.Value + i] = new WaitingWrite(Raft.Term, requests[i].Reply);
        }

        Raft.Settle();
    }

    /// <summary>Answers all the reads after one shared round of heartbeats.</summary>
    public void Read(IReadOnlyList<KvReadRequest> requests)
    {
        if (requests.Count == 0)
        {
            return;
        }

        var ids = new List<long>(requests.Count);
        foreach (var request in requests)
        {
            _reads[++_nextReadId] = request;
            ids.Add(_nextReadId);
        }

        if (!Raft.RequestRead(ids))
        {
            foreach (var id in ids)
            {
                _reads.Remove(id);
            }

            foreach (var request in requests)
            {
                request.Reply(new KvReadReply(KvStatus.NotLeader, null, 0, Raft.LeaderId));
            }

            return;
        }

        Raft.Settle();
    }

    void IRaftApplication.Apply(LogEntry entry)
    {
        var result = Data.Apply(entry);
        if (_writes.Remove(entry.Index, out var waiting))
        {
            // A different term means another leader's entry took this slot, so ours is gone.
            waiting.Reply(waiting.Term == entry.Term && result is not null
                ? new KvWriteReply(KvStatus.Ok, result, Raft.LeaderId)
                : new KvWriteReply(KvStatus.OutcomeUnknown, null, Raft.LeaderId));
        }
    }

    void IRaftApplication.ReadReady(long readId)
    {
        if (_reads.Remove(readId, out var request))
        {
            request.Reply(new KvReadReply(KvStatus.Ok, Data.Get(request.Key), Data.Revision, Raft.LeaderId));
        }
    }

    void IRaftApplication.LeadershipLost()
    {
        foreach (var waiting in _writes.Values)
        {
            waiting.Reply(new KvWriteReply(KvStatus.OutcomeUnknown, null, Raft.LeaderId));
        }

        foreach (var request in _reads.Values)
        {
            // A read changes nothing, so it is always safe to send again.
            request.Reply(new KvReadReply(KvStatus.NotLeader, null, 0, Raft.LeaderId));
        }

        _writes.Clear();
        _reads.Clear();
    }

    private readonly record struct WaitingWrite(long Term, Action<KvWriteReply> Reply);
}
