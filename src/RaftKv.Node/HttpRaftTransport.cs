using System.Threading.Channels;
using RaftKv.Core.Raft;

namespace RaftKv.Node;

/// <summary>
/// Sends Raft messages as one-way HTTP posts. Each peer has its own short queue and sender, so a dead peer cannot slow
/// down the others. When a queue is full the oldest message goes: Raft resends whatever still matters.
/// </summary>
public sealed class HttpRaftTransport : IRaftTransport, IAsyncDisposable
{
    private readonly CancellationTokenSource _stop = new();
    private readonly HttpClient _http = new(new SocketsHttpHandler
    {
        ConnectTimeout = TimeSpan.FromMilliseconds(500),
        AllowAutoRedirect = false,
        UseProxy = false,
    })
    {
        Timeout = TimeSpan.FromSeconds(2),
    };

    private readonly Dictionary<int, Channel<RaftMessage>> _queues = [];
    private readonly List<Task> _senders = [];

    public HttpRaftTransport(NodeSettings settings)
    {
        foreach (var (id, url) in settings.Members.Where(m => m.Key != settings.NodeId))
        {
            var queue = Channel.CreateBounded<RaftMessage>(new BoundedChannelOptions(64)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
                SingleWriter = true,
            });
            _queues[id] = queue;
            _senders.Add(Task.Run(() => SendLoopAsync(url, queue.Reader)));
        }
    }

    public void Send(int to, RaftMessage message) => _queues[to].Writer.TryWrite(message);

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        await Task.WhenAll(_senders);
        _http.Dispose();
        _stop.Dispose();
    }

    private async Task SendLoopAsync(Uri peer, ChannelReader<RaftMessage> queue)
    {
        try
        {
            await foreach (var message in queue.ReadAllAsync(_stop.Token))
            {
                await PostAsync(peer, message);
            }
        }
        catch (OperationCanceledException) when (_stop.IsCancellationRequested)
        {
            // Shutting down.
        }
    }

    private async Task PostAsync(Uri peer, RaftMessage message)
    {
        try
        {
            using var content = JsonContent.Create(message, message.GetType());
            using var response = await _http.PostAsync(new Uri(peer, RaftEndpoints.PathFor(message)), content, _stop.Token);
        }
        catch (Exception) when (!_stop.IsCancellationRequested)
        {
            // Refused, timed out or cut off: all the same as a lost message, and the next heartbeat tries again.
            // This catches everything on purpose. If one odd socket error ended the loop, this node would never
            // speak to that peer again.
        }
    }
}
