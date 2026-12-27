using Microsoft.AspNetCore.Mvc;
using RaftKv.Core.Kv;
using RaftKv.Core.Raft;

namespace RaftKv.Node;

public sealed record PutBody(string Value);

/// <param name="Revision">Log index of the write.</param>
/// <param name="Version">Number of writes this key has had since it was created.</param>
public sealed record ReadResponse(string Key, string Value, long Revision, long Version);

/// <param name="Existed">Whether the key existed before.</param>
/// <param name="Replayed">True if this request had already been applied and this is the original answer.</param>
public sealed record WriteResponse(string Key, long Revision, long Version, bool Existed, bool Replayed);

public sealed record LogLine(long Index, long Term, string Kind, string? Key, string? Value, bool Committed);

public sealed record StatusResponse(
    int NodeId,
    string Role,
    long Term,
    int? VotedFor,
    int? LeaderId,
    long CommitIndex,
    long LastApplied,
    long LastLogIndex,
    int Keys,
    IReadOnlyDictionary<int, long>? MatchIndexes,
    IReadOnlyList<LogLine> Log);

public static class KvEndpoints
{
    public const string ClientIdHeader = "X-Client-Id";
    public const string RequestIdHeader = "X-Request-Id";

    private const int MaxKeyLength = 256;
    private const int MaxValueLength = 64 * 1024;
    private const int MaxLogLines = 1000;

    public static void MapKvEndpoints(this WebApplication app)
    {
        var kv = app.MapGroup("/kv/{key}").WithTags("Key-value store");

        kv.MapGet("", ReadAsync)
            .WithSummary("Read a key. The answer includes every write acknowledged before the request was sent.")
            .Produces<ReadResponse>()
            .ProducesProblem(StatusCodes.Status404NotFound)
            .WithClusterErrors();

        kv.MapPut("", (string key, PutBody body, HttpRequest request, NodeRunner node, NodeSettings settings,
                [FromHeader(Name = ClientIdHeader)] string? clientId,
                [FromHeader(Name = RequestIdHeader)] long? requestId,
                CancellationToken cancellation) =>
                WriteAsync(KvOperation.Put, key, body.Value, clientId, requestId, request, node, settings, cancellation))
            .WithSummary("Write a key. 200 means the write is on a majority of disks.")
            .Produces<WriteResponse>()
            .ProducesProblem(StatusCodes.Status409Conflict)
            .WithClusterErrors();

        kv.MapDelete("", (string key, HttpRequest request, NodeRunner node, NodeSettings settings,
                [FromHeader(Name = ClientIdHeader)] string? clientId,
                [FromHeader(Name = RequestIdHeader)] long? requestId,
                CancellationToken cancellation) =>
                WriteAsync(KvOperation.Delete, key, null, clientId, requestId, request, node, settings, cancellation))
            .WithSummary("Delete a key. Deleting a missing key succeeds.")
            .Produces<WriteResponse>()
            .ProducesProblem(StatusCodes.Status409Conflict)
            .WithClusterErrors();

        app.MapGet("/status", StatusAsync)
            .WithTags("Cluster")
            .WithSummary("This node's own view: role, term, commit index and the end of its log.")
            .Produces<StatusResponse>();

        app.MapGet("/health", () => Results.Ok(new { status = "ok" })).WithTags("Cluster").WithSummary("Process is up.");
    }

    private static RouteHandlerBuilder WithClusterErrors(this RouteHandlerBuilder route) => route
        .Produces(StatusCodes.Status307TemporaryRedirect)
        .ProducesProblem(StatusCodes.Status400BadRequest)
        .ProducesProblem(StatusCodes.Status503ServiceUnavailable)
        .ProducesProblem(StatusCodes.Status504GatewayTimeout);

    private static async Task<IResult> ReadAsync(
        string key, HttpRequest request, NodeRunner node, NodeSettings settings, CancellationToken cancellation)
    {
        if (CheckKey(key) is { } problem)
        {
            return problem;
        }

        using var timeout = StartTimeout(settings, cancellation);
        KvReadReply reply;
        try
        {
            reply = await node.ReadAsync(key, timeout.Token);
        }
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested)
        {
            return Problem(504, "no-majority", "No majority confirmed this node as leader in time. Try again.");
        }

        if (reply.Status != KvStatus.Ok)
        {
            return RedirectToLeader(reply.LeaderId, request, settings);
        }

        return reply.Record is { } record
            ? Results.Ok(new ReadResponse(key, record.Value, record.Revision, record.Version))
            : Problem(404, "key-not-found", $"There is no key '{key}'.");
    }

    private static async Task<IResult> WriteAsync(
        KvOperation operation,
        string key,
        string? value,
        string? clientId,
        long? requestId,
        HttpRequest request,
        NodeRunner node,
        NodeSettings settings,
        CancellationToken cancellation)
    {
        var problem = CheckKey(key) ?? CheckValue(operation, value) ?? CheckRequestId(clientId, requestId);
        if (problem is not null)
        {
            return problem;
        }

        using var timeout = StartTimeout(settings, cancellation);
        KvWriteReply reply;
        try
        {
            var command = new KvCommand(operation, key, value, clientId, requestId ?? 0);
            reply = await node.WriteAsync(command, timeout.Token);
        }
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested)
        {
            return OutcomeUnknown(504);
        }

        return reply switch
        {
            { Status: KvStatus.NotLeader } => RedirectToLeader(reply.LeaderId, request, settings),
            { Status: KvStatus.OutcomeUnknown } => OutcomeUnknown(503),
            { Result.Superseded: true } => Problem(
                409, "request-superseded", $"A newer request from this client was already applied, so {RequestIdHeader} {requestId} was ignored."),
            { Result: { } r } => Results.Ok(new WriteResponse(key, r.Revision, r.Version, r.Existed, r.Replayed)),
            _ => throw new InvalidOperationException("A committed write has no result."),
        };
    }

    private static async Task<StatusResponse> StatusAsync(NodeRunner node, CancellationToken cancellation, int tail = 12) =>
        await node.InspectAsync(
            server =>
            {
                var raft = server.Raft;
                var first = Math.Max(1, raft.LastLogIndex - Math.Clamp(tail, 0, MaxLogLines) + 1);
                var lines = new List<LogLine>();
                for (var i = first; i <= raft.LastLogIndex; i++)
                {
                    lines.Add(Describe(raft.EntryAt(i), i <= raft.CommitIndex));
                }

                return new StatusResponse(
                    raft.Id,
                    raft.Role.ToString().ToLowerInvariant(),
                    raft.Term,
                    raft.VotedFor,
                    raft.LeaderId,
                    raft.CommitIndex,
                    raft.LastApplied,
                    raft.LastLogIndex,
                    server.Data.Records.Count,
                    raft.Role == RaftRole.Leader ? raft.MatchIndexes : null,
                    lines);
            },
            cancellation);

    private static LogLine Describe(LogEntry entry, bool committed)
    {
        if (entry.IsNoOp)
        {
            return new LogLine(entry.Index, entry.Term, "no-op", null, null, committed);
        }

        var command = KvCommand.Decode(entry.Data);
        var value = command.Value is { Length: > 40 } text ? text[..40] + "..." : command.Value;
        return new LogLine(
            entry.Index, entry.Term, command.Operation.ToString().ToLowerInvariant(), command.Key, value, committed);
    }

    private static CancellationTokenSource StartTimeout(NodeSettings settings, CancellationToken cancellation)
    {
        var source = CancellationTokenSource.CreateLinkedTokenSource(cancellation);
        source.CancelAfter(settings.RequestTimeoutMs);
        return source;
    }

    private static IResult RedirectToLeader(int? leaderId, HttpRequest request, NodeSettings settings)
    {
        if (leaderId is not { } leader || leader == settings.NodeId)
        {
            return Problem(503, "no-leader", "The cluster is electing a leader. Nothing was written. Try again.");
        }

        // 307 keeps the method, the body and the request id.
        var target = new Uri(settings.ClientAddresses[leader], request.Path.ToUriComponent());
        return Results.Redirect(target.AbsoluteUri, preserveMethod: true);
    }

    private static IResult OutcomeUnknown(int status) => Problem(
        status,
        "outcome-unknown",
        $"The write may or may not take effect. Send it again with the same {ClientIdHeader} and {RequestIdHeader} to find out safely.");

    /// <summary>ASP.NET Core leaves an escaped slash in a path as "%2F", which would make two keys look the same.</summary>
    private static IResult? CheckKey(string key) =>
        key.Length is > 0 and <= MaxKeyLength && !key.Contains("%2F", StringComparison.OrdinalIgnoreCase)
            ? null
            : Problem(400, "invalid-key", $"Keys have 1 to {MaxKeyLength} characters and no slash.");

    private static IResult? CheckValue(KvOperation operation, string? value) =>
        operation == KvOperation.Delete || value is { Length: <= MaxValueLength }
            ? null
            : Problem(400, "invalid-value", $"The body needs a 'value' of at most {MaxValueLength} characters.");

    private static IResult? CheckRequestId(string? clientId, long? requestId)
    {
        var bothOrNeither = string.IsNullOrEmpty(clientId) == requestId is null;
        return bothOrNeither && requestId is null or > 0 && (clientId?.Length ?? 0) <= MaxKeyLength
            ? null
            : Problem(400, "invalid-request-id", $"Send {ClientIdHeader} together with a positive {RequestIdHeader}, or neither.");
    }

    private static IResult Problem(int status, string type, string detail) =>
        Results.Problem(detail, statusCode: status, type: $"urn:raftkv:{type}");
}
