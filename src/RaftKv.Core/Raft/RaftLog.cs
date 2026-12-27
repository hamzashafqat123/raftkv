namespace RaftKv.Core.Raft;

/// <summary>In-memory copy of the durable log. Indexes start at 1; index 0 is the empty prefix with term 0.</summary>
internal sealed class RaftLog(IEnumerable<LogEntry> entries)
{
    private readonly List<LogEntry> _entries = [.. entries];

    public long LastIndex => _entries.Count;

    public long LastTerm => TermAt(LastIndex);

    public LogEntry this[long index] => _entries[(int)(index - 1)];

    public long TermAt(long index) => index == 0 ? 0 : this[index].Term;

    /// <summary>Same contract as <see cref="IRaftStorage.WriteEntries"/>.</summary>
    public void Write(IReadOnlyList<LogEntry> entries)
    {
        var keep = (int)(entries[0].Index - 1);
        if (keep > _entries.Count)
        {
            throw new RaftSafetyException($"Entry {entries[0].Index} would leave a gap after index {LastIndex}.");
        }

        _entries.RemoveRange(keep, _entries.Count - keep);
        _entries.AddRange(entries);
    }

    public IReadOnlyList<LogEntry> Slice(long from, int maxEntries, int maxBytes)
    {
        var slice = new List<LogEntry>();
        var bytes = 0;
        for (var i = from; i <= LastIndex && slice.Count < maxEntries; i++)
        {
            bytes += this[i].Data.Length;
            if (slice.Count > 0 && bytes > maxBytes)
            {
                break;
            }

            slice.Add(this[i]);
        }

        return slice;
    }

    public long FirstIndexOfTermEndingAt(long index)
    {
        var term = TermAt(index);
        while (index > 1 && TermAt(index - 1) == term)
        {
            index--;
        }

        return index;
    }

    /// <summary>The last index at or below <paramref name="upTo"/> whose entry has this term, or 0.</summary>
    public long LastIndexOfTerm(long term, long upTo)
    {
        var index = Math.Min(upTo, LastIndex);
        while (index > 0 && TermAt(index) > term)
        {
            index--;
        }

        return TermAt(index) == term ? index : 0;
    }
}
