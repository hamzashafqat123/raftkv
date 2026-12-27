using System.Buffers.Binary;
using System.Numerics;
using System.Security.Cryptography;
using RaftKv.Core.Raft;

namespace RaftKv.Node;

/// <summary>The log is damaged in a place that had already been flushed. Starting would mean forgetting promises.</summary>
public sealed class CorruptLogException(string message) : Exception(message);

/// <summary>
/// Raft's persistent state in one append-only file.
///
/// Each call writes one frame and flushes it to the device before returning:
///   [payload length: 4][checksum of the length: 4][checksum of the payload: 4][payload]
///
/// A crash can only damage the last frame, because the next frame is not started until this one is flushed. That
/// gives a clear rule for a bad frame found at start-up: if nothing valid follows it, it was never acknowledged and is
/// cut off; if a valid frame follows it, flushed data has been damaged and the node refuses to start.
/// </summary>
public sealed class WriteAheadLog : IRaftStorage, IDisposable
{
    private const int FrameHeaderSize = 12;
    private const int FormatVersion = 1;
    private const uint HeaderFrameSeed = 0x52414654; // "RAFT"

    private readonly FileStream _lock;
    private readonly FileStream _file;
    private readonly int _nodeId;

    // Random per file and mixed into every checksum, so bytes a client stored can never pass for a frame.
    private uint _checksumSeed;

    public WriteAheadLog(string directory, int nodeId)
    {
        _nodeId = nodeId;
        Directory.CreateDirectory(directory);

        // Two processes writing one log would destroy it. The lock is a file of its own because FileShare.None is the only
        // setting .NET enforces against a second writer on Linux as well as Windows, and it would also block tools that
        // only read the log. The system releases it when the process dies, so a crash never leaves a stale lock.
        _lock = new FileStream(
            Path.Combine(directory, "raft.lock"), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        try
        {
            _file = new FileStream(
                Path.Combine(directory, "raft.wal"),
                FileMode.OpenOrCreate,
                FileAccess.ReadWrite,
                FileShare.Read,
                bufferSize: 0);
        }
        catch
        {
            _lock.Dispose();
            throw;
        }
    }

    private enum FrameKind : byte
    {
        FileHeader = 1,
        TermAndVote = 2,
        Entries = 3,
    }

    /// <summary>Bytes removed from the end of the file by the last <see cref="Load"/>.</summary>
    public long DiscardedBytes { get; private set; }

    public PersistentState Load()
    {
        var bytes = new byte[_file.Length];
        _file.Position = 0;
        _file.ReadExactly(bytes);

        long term = 0;
        int? votedFor = null;
        var entries = new List<LogEntry>();
        var end = 0;

        _checksumSeed = HeaderFrameSeed;
        if (TryReadFrame(bytes, 0, out var payload))
        {
            _checksumSeed = ReadFileHeader(payload);
            end = FrameHeaderSize + payload.Length;
            while (TryReadFrame(bytes, end, out payload))
            {
                using var reader = new BinaryReader(new MemoryStream(payload, writable: false));
                var kind = (FrameKind)reader.ReadByte();
                if (kind == FrameKind.TermAndVote)
                {
                    term = reader.ReadInt64();
                    var vote = reader.ReadInt32();
                    votedFor = vote < 0 ? null : vote;
                }
                else if (kind == FrameKind.Entries)
                {
                    ReadEntries(reader, entries);
                }
                else
                {
                    throw new CorruptLogException($"Unknown frame kind {kind} at byte {end}.");
                }

                end += FrameHeaderSize + payload.Length;
            }

            RefuseIfFlushedDataFollows(bytes, end);
        }
        else if (bytes.Length > MaxHeaderFrameSize)
        {
            throw new CorruptLogException("The file header is damaged but the log is not empty.");
        }

        DiscardedBytes = bytes.Length - end;
        _file.SetLength(end);
        _file.Position = end;
        if (end == 0)
        {
            WriteFileHeader();
        }

        // The previous process may have died between writing and flushing. What we just read must be durable before
        // this node acts on it.
        _file.Flush(flushToDisk: true);
        return new PersistentState(term, votedFor, entries);
    }

    public void SaveTermAndVote(long term, int? votedFor) =>
        WriteFrame(writer =>
        {
            writer.Write((byte)FrameKind.TermAndVote);
            writer.Write(term);
            writer.Write(votedFor ?? -1);
        });

    /// <summary>
    /// Always appends. An entry whose index already exists replaces that entry and all later ones when the file is
    /// read back, so cutting a conflicting tail and adding the new one is a single atomic step.
    /// </summary>
    public void WriteEntries(IReadOnlyList<LogEntry> entries) =>
        WriteFrame(writer =>
        {
            writer.Write((byte)FrameKind.Entries);
            writer.Write(entries.Count);
            foreach (var entry in entries)
            {
                writer.Write(entry.Index);
                writer.Write(entry.Term);
                writer.Write(entry.Data.Length);
                writer.Write(entry.Data);
            }
        });

    public void Dispose()
    {
        _file.Dispose();
        _lock.Dispose();
    }

    // kind (1) + version (4) + node id (4) + seed (4), plus the frame header
    private const int MaxHeaderFrameSize = FrameHeaderSize + 13;

    private static void ReadEntries(BinaryReader reader, List<LogEntry> entries)
    {
        var count = reader.ReadInt32();
        for (var i = 0; i < count; i++)
        {
            var index = reader.ReadInt64();
            var term = reader.ReadInt64();
            var data = reader.ReadBytes(reader.ReadInt32());
            if (index < 1 || index > entries.Count + 1)
            {
                throw new CorruptLogException($"Entry {index} follows entry {entries.Count}.");
            }

            var keep = (int)index - 1;
            entries.RemoveRange(keep, entries.Count - keep);
            entries.Add(new LogEntry(index, term, data));
        }
    }

    private void WriteFileHeader()
    {
        var seed = BitConverter.ToUInt32(RandomNumberGenerator.GetBytes(4));
        _checksumSeed = HeaderFrameSeed;
        WriteFrame(writer =>
        {
            writer.Write((byte)FrameKind.FileHeader);
            writer.Write(FormatVersion);
            writer.Write(_nodeId);
            writer.Write(seed);
        });
        _checksumSeed = seed;
    }

    private uint ReadFileHeader(byte[] payload)
    {
        using var reader = new BinaryReader(new MemoryStream(payload, writable: false));
        var kind = (FrameKind)reader.ReadByte();
        var version = reader.ReadInt32();
        if (kind != FrameKind.FileHeader || version != FormatVersion)
        {
            throw new CorruptLogException($"Not a RaftKV log of format {FormatVersion}.");
        }

        var owner = reader.ReadInt32();
        if (owner != _nodeId)
        {
            throw new CorruptLogException($"This log belongs to node {owner}, not node {_nodeId}.");
        }

        return reader.ReadUInt32();
    }

    private void WriteFrame(Action<BinaryWriter> writePayload)
    {
        using var buffer = new MemoryStream();
        using var writer = new BinaryWriter(buffer);
        buffer.Position = FrameHeaderSize;
        writePayload(writer);
        writer.Flush();

        var frame = buffer.GetBuffer().AsSpan(0, (int)buffer.Length);
        var payload = frame[FrameHeaderSize..];
        BinaryPrimitives.WriteInt32LittleEndian(frame, payload.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(frame[4..], Checksum(frame[..4]));
        BinaryPrimitives.WriteUInt32LittleEndian(frame[8..], Checksum(payload));

        _file.Write(frame);
        _file.Flush(flushToDisk: true);
    }

    private bool TryReadFrame(byte[] bytes, int at, out byte[] payload)
    {
        payload = [];
        if (bytes.Length - at < FrameHeaderSize)
        {
            return false;
        }

        var header = bytes.AsSpan(at, FrameHeaderSize);
        var length = BinaryPrimitives.ReadInt32LittleEndian(header);
        if (length <= 0
            || Checksum(header[..4]) != BinaryPrimitives.ReadUInt32LittleEndian(header[4..])
            || length > bytes.Length - at - FrameHeaderSize)
        {
            return false;
        }

        var body = bytes.AsSpan(at + FrameHeaderSize, length);
        if (Checksum(body) != BinaryPrimitives.ReadUInt32LittleEndian(header[8..]))
        {
            return false;
        }

        payload = body.ToArray();
        return true;
    }

    private void RefuseIfFlushedDataFollows(byte[] bytes, int badFrame)
    {
        for (var at = badFrame + 1; at < bytes.Length; at++)
        {
            if (TryReadFrame(bytes, at, out _))
            {
                throw new CorruptLogException(
                    $"The frame at byte {badFrame} is damaged but a valid one follows at byte {at}. "
                    + "Acknowledged data would be lost, so this node will not start.");
            }
        }
    }

    private uint Checksum(ReadOnlySpan<byte> data)
    {
        var crc = ~_checksumSeed;
        while (data.Length >= 8)
        {
            crc = BitOperations.Crc32C(crc, BinaryPrimitives.ReadUInt64LittleEndian(data));
            data = data[8..];
        }

        foreach (var b in data)
        {
            crc = BitOperations.Crc32C(crc, b);
        }

        return ~crc;
    }
}
