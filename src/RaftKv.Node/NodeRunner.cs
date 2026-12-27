using System.Collections.Concurrent;
using RaftKv.Core.Kv;
using RaftKv.Core.Raft;

namespace RaftKv.Node;

/// <summary>
/// Owns the only thread that touches Raft state. HTTP handlers put work in the inbox and await an answer, so the
/// consensus code needs no locks. Writes that queue up while the disk is busy share the next flush.
/// </summary>
public sealed class NodeRunner : IHostedService, IDisposable
{
    private const int TickMs = 15;
    private const int MaxBatch = 512;

    private readonly BlockingCollection<object> _inbox = [];
    private readonly NodeSettings _settings;
    private readonly IRaftStorage _storage;
    private readonly IRaftTransport _transport;
    private readonly IHostApplicationLifetime _lifetime;
    private readonly ILogger<NodeRunner> _logger;
    private readonly Thread _thread;
    private volatile bool _stopping;

    public NodeRunner(
        NodeSettings settings,
        IRaftStorage storage,
        IRaftTransport transport,
        IHostApplicationLifetime lifetime,
        ILogger<NodeRunner> logger)
    {
        _settings = settings;
        _storage = storage;
        _transport = transport;
        _lifetime = lifetime;
        _logger = logger;
        _thread = new Thread(Run) { IsBackground = true, Name = "raft" };
    }

    public void Receive(RaftMessage message) => _inbox.Add(message);

    public Task<KvWriteReply> WriteAsync(KvCommand command, CancellationToken cancellation)
    {
        var reply = NewReply<KvWriteReply>();
        _inbox.Add(new KvWriteRequest(command, r => reply.TrySetResult(r)), cancellation);
        return reply.Task.WaitAsync(cancellation);
    }

    public Task<KvReadReply> ReadAsync(string key, CancellationToken cancellation)
    {
        var reply = NewReply<KvReadReply>();
        _inbox.Add(new KvReadRequest(key, r => reply.TrySetResult(r)), cancellation);
        return reply.Task.WaitAsync(cancellation);
    }

    /// <summary>Runs a query on the Raft thread, so it sees one consistent moment.</summary>
    public Task<T> InspectAsync<T>(Func<KvServer, T> query, CancellationToken cancellation)
    {
        var reply = NewReply<T>();
        _inbox.Add(new Action<KvServer>(server => reply.TrySetResult(query(server))), cancellation);
        return reply.Task.WaitAsync(cancellation);
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _thread.Start();
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        _stopping = true;
        return Task.Run(() => _thread.Join(TimeSpan.FromSeconds(5)), cancellationToken);
    }

    public void Dispose() => _inbox.Dispose();

    private static TaskCompletionSource<T> NewReply<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private void Run()
    {
        try
        {
            var server = new KvServer(
                _settings.NodeId,
                _settings.Members.Keys,
                _settings.RaftOptions,
                _storage,
                _transport,
                new SystemClock(),
                new SystemRandom());
            _logger.LogInformation(
                "Node {Id} recovered term {Term} and {Count} log entries", server.Raft.Id, server.Raft.Term, server.Raft.LastLogIndex);

            var (role, term) = (server.Raft.Role, server.Raft.Term);
            while (!_stopping)
            {
                HandleBatch(server);
                server.Tick();
                if ((server.Raft.Role, server.Raft.Term) != (role, term))
                {
                    (role, term) = (server.Raft.Role, server.Raft.Term);
                    _logger.LogInformation("Node {Id} is {Role} in term {Term}", server.Raft.Id, role, term);
                }
            }
        }
        catch (Exception e)
        {
            // After a failed write we no longer know what is on disk, so carrying on could break a promise already
            // made. Stop, and let a restart read back what is really there.
            _logger.LogCritical(e, "Node {Id} stopped because it can no longer vouch for its state", _settings.NodeId);
            Environment.ExitCode = 1;
            _lifetime.StopApplication();
        }
    }

    private void HandleBatch(KvServer server)
    {
        var writes = new List<KvWriteRequest>();
        var reads = new List<KvReadRequest>();
        var wait = TickMs;
        for (var i = 0; i < MaxBatch && _inbox.TryTake(out var item, wait); i++)
        {
            wait = 0;
            switch (item)
            {
                case RaftMessage message:
                    server.Receive(message);
                    break;
                case KvWriteRequest write:
                    writes.Add(write);
                    break;
                case KvReadRequest read:
                    reads.Add(read);
                    break;
                case Action<KvServer> inspect:
                    inspect(server);
                    break;
            }
        }

        server.Write(writes);
        server.Read(reads);
    }

    private sealed class SystemClock : IClock
    {
        public long NowMs => Environment.TickCount64;
    }

    private sealed class SystemRandom : IRandom
    {
        public int Next(int minInclusive, int maxExclusive) => Random.Shared.Next(minInclusive, maxExclusive);
    }
}
