using RaftKv.Core.Kv;
using RaftKv.Core.Raft;

namespace RaftKv.Tests;

public sealed class KvStateMachineTests
{
    private readonly KvStateMachine _data = new();

    [Fact]
    public void A_repeated_request_is_applied_once_and_gets_the_first_answer()
    {
        var first = Apply(Put("a", "1", request: 1));
        var again = Apply(Put("a", "1", request: 1));

        Assert.Equal(first with { Replayed = true }, again);
        Assert.Equal(new KvRecord("1", 1, 1), _data.Get("a"));
    }

    [Fact]
    public void A_late_copy_of_an_older_request_cannot_undo_a_newer_one()
    {
        Apply(Put("a", "old", request: 1));
        Apply(Put("a", "new", request: 2));
        var late = Apply(Put("a", "old", request: 1));

        Assert.True(late.Superseded);
        Assert.Equal("new", _data.Get("a")?.Value);
    }

    [Fact]
    public void Request_ids_of_different_clients_are_independent()
    {
        Apply(Put("a", "1", request: 1, client: "x"));
        Apply(Put("a", "2", request: 1, client: "y"));
        Assert.Equal(("2", 2L), (_data.Get("a")!.Value, _data.Get("a")!.Version));
    }

    [Fact]
    public void Writes_without_a_client_id_are_all_applied()
    {
        Apply(new KvCommand(KvOperation.Put, "a", "1", null, 0));
        Apply(new KvCommand(KvOperation.Put, "a", "1", null, 0));
        Assert.Equal(2, _data.Get("a")!.Version);
    }

    [Fact]
    public void Delete_reports_whether_the_key_existed_and_restarts_its_version()
    {
        Apply(Put("a", "1", request: 1));
        Assert.True(Apply(new KvCommand(KvOperation.Delete, "a", null, "c", 2)).Existed);
        Assert.False(Apply(new KvCommand(KvOperation.Delete, "a", null, "c", 3)).Existed);
        Assert.Null(_data.Get("a"));
        Assert.Equal(1, Apply(Put("a", "2", request: 4)).Version);
    }

    [Fact]
    public void Entries_must_arrive_in_order()
    {
        Assert.Throws<RaftSafetyException>(() => _data.Apply(new LogEntry(2, 1, [])));
    }

    [Theory]
    [InlineData(KvOperation.Put, "")]
    [InlineData(KvOperation.Put, "زبان and emoji-free text")]
    [InlineData(KvOperation.Delete, null)]
    public void Commands_survive_encoding(KvOperation operation, string? value)
    {
        var command = new KvCommand(operation, "key/with spaces", value, "client", long.MaxValue);
        Assert.Equal(command, KvCommand.Decode(command.Encode()));
    }

    private static KvCommand Put(string key, string value, long request, string client = "c") =>
        new(KvOperation.Put, key, value, client, request);

    private KvWriteResult Apply(KvCommand command) =>
        _data.Apply(new LogEntry(_data.Revision + 1, 1, command.Encode()))!;
}
