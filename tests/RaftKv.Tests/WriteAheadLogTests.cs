using RaftKv.Core.Raft;
using RaftKv.Node;

namespace RaftKv.Tests;

public sealed class WriteAheadLogTests : IDisposable
{
    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"raftkv-wal-{Guid.NewGuid():N}");

    private string FilePath => Path.Combine(_directory, "raft.wal");

    [Fact]
    public void Everything_written_is_read_back()
    {
        Write(wal =>
        {
            wal.SaveTermAndVote(3, 2);
            wal.WriteEntries([Entry(1, 1), Entry(2, 3)]);
            wal.SaveTermAndVote(4, null);
        });

        var state = Read();
        Assert.Equal((4L, null), (state.Term, state.VotedFor));
        Assert.Equal([(1L, 1L), (2L, 3L)], state.Entries.Select(e => (e.Index, e.Term)));
        Assert.Equal(Entry(2, 3).Data, state.Entries[1].Data);
    }

    [Fact]
    public void Writing_an_existing_index_replaces_the_tail()
    {
        Write(wal =>
        {
            wal.WriteEntries([Entry(1, 1), Entry(2, 1), Entry(3, 1)]);
            wal.WriteEntries([Entry(2, 2)]);
        });
        Assert.Equal([1L, 2L], Read().Entries.Select(e => e.Term));
    }

    /// <summary>Cuts the file at every possible byte. Whatever was flushed before the last write must always survive.</summary>
    [Fact]
    public void A_write_cut_off_at_any_byte_leaves_the_earlier_ones_intact()
    {
        long before = 0;
        Write(wal =>
        {
            wal.SaveTermAndVote(1, 1);
            wal.WriteEntries([Entry(1, 1)]);
            before = new FileInfo(FilePath).Length;
            wal.WriteEntries([Entry(2, 1), Entry(3, 1)]);
        });
        var full = File.ReadAllBytes(FilePath);

        for (var length = (int)before; length < full.Length; length++)
        {
            File.WriteAllBytes(FilePath, full[..length]);
            Assert.Single(Read().Entries);

            // The log must be usable again, not just readable.
            Write(wal => wal.WriteEntries([Entry(2, 2)]));
            Assert.Equal([1L, 2L], Read().Entries.Select(e => e.Term));
        }
    }

    /// <summary>Some file systems grow the file first and fill it in later, so a torn write can also read as zeros or junk.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(255)]
    public void A_last_write_that_never_reached_the_disk_is_discarded(byte filler)
    {
        long before = 0;
        Write(wal =>
        {
            wal.WriteEntries([Entry(1, 1)]);
            before = new FileInfo(FilePath).Length;
            wal.WriteEntries([Entry(2, 1)]);
        });
        var bytes = File.ReadAllBytes(FilePath);
        bytes.AsSpan((int)before).Fill(filler);
        File.WriteAllBytes(FilePath, bytes);
        Assert.Single(Read().Entries);
    }

    [Fact]
    public void Damage_before_the_last_write_stops_the_node_instead_of_losing_data()
    {
        long before = 0;
        Write(wal =>
        {
            before = new FileInfo(FilePath).Length;
            wal.WriteEntries([Entry(1, 1)]);
            wal.WriteEntries([Entry(2, 1)]);
        });
        var good = File.ReadAllBytes(FilePath);

        // Every byte of the first entry's frame, its length field included.
        var frame = (good.Length - (int)before) / 2;
        for (var i = (int)before; i < before + frame; i++)
        {
            var bad = (byte[])good.Clone();
            bad[i] ^= 0x10;
            File.WriteAllBytes(FilePath, bad);
            Assert.Throws<CorruptLogException>(Read);
        }
    }

    [Fact]
    public void A_crash_while_creating_the_file_starts_an_empty_log()
    {
        Write(_ => { });
        var header = File.ReadAllBytes(FilePath);
        for (var length = 0; length < header.Length; length++)
        {
            File.WriteAllBytes(FilePath, header[..length]);
            Assert.Empty(Read().Entries);
        }
    }

    [Fact]
    public void A_node_refuses_another_nodes_log()
    {
        Write(_ => { });
        using var wal = new WriteAheadLog(_directory, nodeId: 2);
        Assert.Throws<CorruptLogException>(wal.Load);
    }

    [Fact]
    public void Two_processes_cannot_open_the_same_log()
    {
        using (var first = new WriteAheadLog(_directory, nodeId: 1))
        {
            first.Load();
            Assert.Throws<IOException>(() => new WriteAheadLog(_directory, nodeId: 1));

            // The refused attempt must leave the owner able to write, and must not block a tool that only reads.
            first.SaveTermAndVote(4, votedFor: 1);
            using var reader = new FileStream(FilePath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            Assert.True(reader.Length > 0);
        }

        Assert.Equal(4, Read().Term);
    }

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private static LogEntry Entry(long index, long term) => ScriptedNode.Entry(index, term);

    private void Write(Action<WriteAheadLog> write)
    {
        using var wal = new WriteAheadLog(_directory, nodeId: 1);
        wal.Load();
        write(wal);
    }

    private PersistentState Read()
    {
        using var wal = new WriteAheadLog(_directory, nodeId: 1);
        return wal.Load();
    }
}
