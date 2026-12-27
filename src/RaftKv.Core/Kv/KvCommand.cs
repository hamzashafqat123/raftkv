using System.Text;

namespace RaftKv.Core.Kv;

public enum KvOperation : byte
{
    Put = 1,
    Delete = 2,
}

/// <summary>
/// A write as stored in the replicated log. When <paramref name="ClientId"/> is set, (ClientId, RequestId) identifies
/// the request, so a retry that ends up in the log twice changes the data only once.
/// </summary>
public sealed record KvCommand(KvOperation Operation, string Key, string? Value, string? ClientId, long RequestId)
{
    public byte[] Encode()
    {
        using var buffer = new MemoryStream();
        using var writer = new BinaryWriter(buffer, Encoding.UTF8);
        writer.Write((byte)Operation);
        writer.Write(ClientId ?? "");
        writer.Write(RequestId);
        writer.Write(Key);
        writer.Write(Value ?? "");
        writer.Flush();
        return buffer.ToArray();
    }

    public static KvCommand Decode(byte[] data)
    {
        using var reader = new BinaryReader(new MemoryStream(data, writable: false), Encoding.UTF8);
        var operation = (KvOperation)reader.ReadByte();
        var clientId = reader.ReadString();
        var requestId = reader.ReadInt64();
        var key = reader.ReadString();
        var value = reader.ReadString();
        return new KvCommand(
            operation,
            key,
            operation == KvOperation.Put ? value : null,
            clientId.Length == 0 ? null : clientId,
            requestId);
    }
}
