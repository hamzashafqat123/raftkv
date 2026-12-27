using RaftKv.Core.Raft;

namespace RaftKv.Node;

/// <summary>
/// Where other nodes post messages. Accepting one means "received", not "agreed": answers travel separately.
/// The sender is not authenticated, so these paths must only be reachable from the other nodes.
/// </summary>
public static class RaftEndpoints
{
    public static string PathFor(RaftMessage message) => message switch
    {
        RequestVote => "/raft/request-vote",
        RequestVoteReply => "/raft/request-vote-reply",
        AppendEntries => "/raft/append-entries",
        AppendEntriesReply => "/raft/append-entries-reply",
        _ => throw new ArgumentOutOfRangeException(nameof(message)),
    };

    public static void MapRaftEndpoints(this WebApplication app)
    {
        var group = app.MapGroup("/raft").ExcludeFromDescription();
        group.MapPost("/request-vote", (RequestVote m, NodeRunner node, NodeSettings settings) => Accept(m, node, settings));
        group.MapPost("/request-vote-reply", (RequestVoteReply m, NodeRunner node, NodeSettings settings) => Accept(m, node, settings));
        group.MapPost("/append-entries", (AppendEntries m, NodeRunner node, NodeSettings settings) => Accept(m, node, settings));
        group.MapPost("/append-entries-reply", (AppendEntriesReply m, NodeRunner node, NodeSettings settings) => Accept(m, node, settings));
    }

    private static IResult Accept(RaftMessage message, NodeRunner node, NodeSettings settings)
    {
        if (!settings.Members.ContainsKey(message.From) || !IsWellFormed(message))
        {
            return Results.Problem("Not a valid message from a member of this cluster.", statusCode: 400);
        }

        node.Receive(message);
        return Results.Accepted();
    }

    /// <summary>The consensus code stops the node on impossible input, so nonsense has to be turned away here.</summary>
    private static bool IsWellFormed(RaftMessage message) => message.Term > 0 && message switch
    {
        RequestVote m => m is { LastLogIndex: >= 0, LastLogTerm: >= 0 },
        AppendEntries m => m is { PrevLogIndex: >= 0, PrevLogTerm: >= 0, Entries: not null }
            && m.Entries.Select((entry, i) => entry is { Data: not null, Term: > 0 } && entry.Index == m.PrevLogIndex + 1 + i)
                .All(ok => ok),
        _ => true,
    };
}
