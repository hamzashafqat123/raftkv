using RaftKv.Core.Raft;

namespace RaftKv.Core.Kv;

/// <param name="Revision">Log index of the write that produced this value.</param>
/// <param name="Version">How many writes this key has had since it was created. A write applied twice would show here.</param>
public sealed record KvRecord(string Value, long Revision, long Version);

/// <param name="Revision">Log index at which the write took effect.</param>
/// <param name="Version">Version of the key after a put; 0 after a delete.</param>
/// <param name="Existed">Whether the key existed before the write.</param>
/// <param name="Replayed">True if this request was already applied and this is the remembered answer.</param>
/// <param name="Superseded">True if the client has since had a newer request applied, so this one was ignored.</param>
public sealed record KvWriteResult(long Revision, long Version, bool Existed, bool Replayed = false, bool Superseded = false);

/// <summary>
/// The data every node builds by applying the same log in the same order. It must stay a pure function of that log:
/// no clocks, no randomness, nothing local.
/// </summary>
public sealed class KvStateMachine
{
    private readonly Dictionary<string, KvRecord> _records = [];
    private readonly Dictionary<string, Session> _sessions = [];

    /// <summary>Index of the last log entry applied, no-ops included.</summary>
    public long Revision { get; private set; }

    public IReadOnlyDictionary<string, KvRecord> Records => _records;

    public KvRecord? Get(string key) => _records.GetValueOrDefault(key);

    /// <summary>Applies one committed entry. Returns null for a no-op.</summary>
    public KvWriteResult? Apply(LogEntry entry)
    {
        if (entry.Index != Revision + 1)
        {
            throw new RaftSafetyException($"Entry {entry.Index} applied after entry {Revision}.");
        }

        Revision = entry.Index;
        if (entry.IsNoOp)
        {
            return null;
        }

        var command = KvCommand.Decode(entry.Data);
        if (command.ClientId is null)
        {
            return Execute(command);
        }

        // The check belongs here and not in the HTTP layer: here it is part of the replicated state, so a new leader
        // knows about requests the old leader applied.
        if (_sessions.TryGetValue(command.ClientId, out var session))
        {
            if (command.RequestId == session.RequestId)
            {
                return session.Result with { Replayed = true };
            }

            if (command.RequestId < session.RequestId)
            {
                return new KvWriteResult(Revision, 0, Existed: false, Superseded: true);
            }
        }

        var result = Execute(command);
        _sessions[command.ClientId] = new Session(command.RequestId, result);
        return result;
    }

    private KvWriteResult Execute(KvCommand command)
    {
        var previous = Get(command.Key);
        if (command.Operation == KvOperation.Delete)
        {
            _records.Remove(command.Key);
            return new KvWriteResult(Revision, 0, previous is not null);
        }

        var version = (previous?.Version ?? 0) + 1;
        _records[command.Key] = new KvRecord(command.Value!, Revision, version);
        return new KvWriteResult(Revision, version, previous is not null);
    }

    private sealed record Session(long RequestId, KvWriteResult Result);
}
