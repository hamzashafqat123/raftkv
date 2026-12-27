using RaftKv.Core.Raft;

namespace RaftKv.Simulator;

public sealed class SimulatedCrashException : Exception;

/// <summary>Deliberately broken disks. The tests use them to show that the checker notices when a promise is broken.</summary>
public enum DiskFault
{
    None,

    /// <summary>The vote is not flushed, so a restarted node can vote twice in one term.</summary>
    ForgetsVoteOnCrash,

    /// <summary>Entries are acknowledged before they are flushed, so a crash loses the newest ones.</summary>
    LosesTailOnCrash,
}

/// <summary>
/// One node's stable storage. It outlives crashes of the node. It can be told to fail in the middle of an upcoming
/// write, after saving only some of the entries.
/// </summary>
public sealed class SimDisk(SeededRandom random, DiskFault fault) : IRaftStorage
{
    private readonly List<LogEntry> _log = [];
    private long _term;
    private int? _votedFor;
    private int _writesUntilCrash = -1;

    public IReadOnlyList<LogEntry> Log => _log;

    /// <summary>Called with every entry that reaches the disk, and the term of the entry before it.</summary>
    public Action<LogEntry, long>? EntryStored { get; set; }

    /// <summary>Called with the first index removed when a conflicting tail is replaced.</summary>
    public Action<long>? TailRemoved { get; set; }

    public PersistentState Load() => new(_term, _votedFor, [.. _log]);

    public void CrashDuringUpcomingWrite() => _writesUntilCrash = random.Next(0, 4);

    public void SaveTermAndVote(long term, int? votedFor)
    {
        var crash = CrashNow();
        if (crash && random.Chance(0.5))
        {
            throw new SimulatedCrashException();
        }

        _term = term;
        _votedFor = votedFor;
        if (crash)
        {
            throw new SimulatedCrashException();
        }
    }

    public void WriteEntries(IReadOnlyList<LogEntry> entries)
    {
        var crash = CrashNow();
        var survives = crash ? random.Next(0, entries.Count + 1) : entries.Count;
        if (survives > 0)
        {
            var keep = (int)(entries[0].Index - 1);
            if (keep < _log.Count)
            {
                TailRemoved?.Invoke(keep + 1);
                _log.RemoveRange(keep, _log.Count - keep);
            }

            for (var i = 0; i < survives; i++)
            {
                var previousTerm = _log.Count == 0 ? 0 : _log[^1].Term;
                _log.Add(entries[i]);
                EntryStored?.Invoke(entries[i], previousTerm);
            }
        }

        if (crash)
        {
            throw new SimulatedCrashException();
        }
    }

    public void OnCrash()
    {
        _writesUntilCrash = -1;
        if (fault == DiskFault.ForgetsVoteOnCrash)
        {
            _votedFor = null;
        }
        else if (fault == DiskFault.LosesTailOnCrash && _log.Count > 0)
        {
            var lost = Math.Min(_log.Count, random.Next(1, 4));
            _log.RemoveRange(_log.Count - lost, lost);
        }
    }

    private bool CrashNow() => _writesUntilCrash >= 0 && _writesUntilCrash-- == 0;
}
