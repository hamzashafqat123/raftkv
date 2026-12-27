using System.Net;
using System.Net.Http.Json;

namespace RaftKv.Client;

public sealed record ReadResult(string Key, string Value, long Revision, long Version);

public sealed record WriteResult(string Key, long Revision, long Version, bool Existed, bool Replayed);

/// <summary>
/// Client for a RaftKV cluster. It finds the leader, and it repeats a failed write with the same request id until it
/// has an answer, so a write is applied once even if the leader dies between applying it and replying.
/// </summary>
public sealed class RaftKvClient : IDisposable
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromMilliseconds(50);

    private readonly Uri[] _nodes;
    private readonly HttpClient _http;

    // The server remembers only the newest request per client, so a client may have one write in progress at a time.
    private readonly SemaphoreSlim _oneWrite = new(1, 1);
    private long _requestId;
    private volatile Uri _target;
    private volatile FailedNode? _lastFailed;

    public RaftKvClient(IEnumerable<Uri> nodes, TimeSpan? attemptTimeout = null)
    {
        _nodes = [.. nodes];
        _target = _nodes[0];
        _http = new HttpClient(new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            ConnectTimeout = TimeSpan.FromMilliseconds(500),
            UseProxy = false,
        })
        {
            Timeout = attemptTimeout ?? TimeSpan.FromSeconds(4),
        };
    }

    /// <summary>Random, so two client processes never share request ids.</summary>
    public string ClientId { get; } = Guid.NewGuid().ToString("N");

    /// <summary>How long to keep trying before giving up with a <see cref="TimeoutException"/>.</summary>
    public TimeSpan Deadline { get; init; } = TimeSpan.FromSeconds(30);

    public Task<WriteResult> PutAsync(string key, string value, CancellationToken cancellation = default) =>
        WriteAsync(HttpMethod.Put, key, new { value }, cancellation);

    public Task<WriteResult> DeleteAsync(string key, CancellationToken cancellation = default) =>
        WriteAsync(HttpMethod.Delete, key, null, cancellation);

    /// <summary>Linearizable read. Returns null if the key does not exist.</summary>
    public async Task<ReadResult?> GetAsync(string key, CancellationToken cancellation = default)
    {
        using var response = await SendUntilAnsweredAsync(() => new HttpRequestMessage(HttpMethod.Get, PathOf(key)), cancellation);
        return response.StatusCode == HttpStatusCode.NotFound
            ? null
            : await response.Content.ReadFromJsonAsync<ReadResult>(cancellation);
    }

    public void Dispose()
    {
        _http.Dispose();
        _oneWrite.Dispose();
    }

    private static string PathOf(string key) => $"/kv/{Uri.EscapeDataString(key)}";

    private async Task<WriteResult> WriteAsync(HttpMethod method, string key, object? body, CancellationToken cancellation)
    {
        await _oneWrite.WaitAsync(cancellation);
        try
        {
            var requestId = ++_requestId;
            using var response = await SendUntilAnsweredAsync(
                () =>
                {
                    var request = new HttpRequestMessage(method, PathOf(key));
                    request.Headers.Add("X-Client-Id", ClientId);
                    request.Headers.Add("X-Request-Id", requestId.ToString());
                    request.Content = body is null ? null : JsonContent.Create(body);
                    return request;
                },
                cancellation);
            return (await response.Content.ReadFromJsonAsync<WriteResult>(cancellation))!;
        }
        finally
        {
            _oneWrite.Release();
        }
    }

    private async Task<HttpResponseMessage> SendUntilAnsweredAsync(
        Func<HttpRequestMessage> newRequest, CancellationToken cancellation)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellation);
        deadline.CancelAfter(Deadline);
        var redirected = false;
        try
        {
            while (true)
            {
                var target = _target;
                if (await TrySendAsync(target, newRequest, deadline.Token) is { } answer)
                {
                    return answer;
                }

                if (_target != target && !redirected)
                {
                    redirected = true;
                    continue;
                }

                // Wait before every further attempt: two followers with old information can point at each other.
                if (_target == target)
                {
                    _target = NodeAfter(target);
                }

                await Task.Delay(RetryDelay, deadline.Token);
            }
        }
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested)
        {
            throw new TimeoutException($"No answer from the cluster within {Deadline.TotalSeconds:F0} s.");
        }
    }

    /// <summary>One attempt. Returns null if it should be repeated, possibly after moving to another node.</summary>
    private async Task<HttpResponseMessage?> TrySendAsync(
        Uri target, Func<HttpRequestMessage> newRequest, CancellationToken cancellation)
    {
        HttpResponseMessage response;
        try
        {
            using var request = newRequest();
            request.RequestUri = new Uri(target, request.RequestUri!);
            response = await _http.SendAsync(request, cancellation);
        }
        catch (Exception e) when (e is HttpRequestException or OperationCanceledException or ObjectDisposedException
            && !cancellation.IsCancellationRequested)
        {
            // ObjectDisposedException: .NET 8 can leak it from the socket when a connect attempt times out.
            _lastFailed = new FailedNode(target, Environment.TickCount64);
            return null;
        }

        if (response.IsSuccessStatusCode || response.StatusCode == HttpStatusCode.NotFound)
        {
            return response;
        }

        using (response)
        {
            if (response.StatusCode == HttpStatusCode.TemporaryRedirect && response.Headers.Location is { } leader)
            {
                // Until the election is over, followers still point at the dead leader. Do not walk back into it.
                var next = new Uri(leader.GetLeftPart(UriPartial.Authority));
                if (!FailedRecently(next))
                {
                    _target = next;
                }

                return null;
            }

            if ((int)response.StatusCode >= 500)
            {
                return null;
            }

            throw new HttpRequestException(
                await response.Content.ReadAsStringAsync(cancellation), null, response.StatusCode);
        }
    }

    private Uri NodeAfter(Uri node)
    {
        var at = Array.IndexOf(_nodes, node);
        var next = _nodes[(at + 1) % _nodes.Length];
        return FailedRecently(next) ? _nodes[(at + 2) % _nodes.Length] : next;
    }

    /// <summary>Connecting to a dead node can take the full connect timeout, so leave it alone for a moment.</summary>
    private bool FailedRecently(Uri node) =>
        _lastFailed is { } failed && failed.Node == node && Environment.TickCount64 - failed.At < 1000;

    private sealed record FailedNode(Uri Node, long At);
}
