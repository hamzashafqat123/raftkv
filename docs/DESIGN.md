# RaftKV design notes

## The problem

Keep a key-value store available and correct when one of three machines stops. "Correct" means four things to a client:
1. A write that was acknowledged is never lost while a majority of nodes survives.
2. A write takes effect once, even if it had to be sent twice.
3. A read includes every write that was acknowledged before the read was sent.
4. When the store cannot promise this, it says so instead of guessing.

## The approach

All nodes apply the same writes in the same order, so they all hold the same data. Raft makes them agree on that order. One node at a time is leader; it alone adds to the log. An entry counts as committed once it is on the disks of a majority. Any two majorities share a node, so the next leader always comes from a group that has every committed entry.

| Layer | Where | Job |
|---|---|---|
| Consensus | `RaftKv.Core/Raft/RaftNode.cs` | Elections, replication, commit rule, read rounds. No I/O. |
| Data | `RaftKv.Core/Kv` | Applies committed entries, recognises repeated requests, answers waiting clients. No I/O. |
| Host | `RaftKv.Node` | One thread around the core, write-ahead log, HTTP. |

## Data model

- **Persistent, per node:** current term, vote in that term, log entries `(index, term, bytes)`.
- **In memory, rebuilt from the log:** `key -> (value, revision, version)` and `client id -> (last request number, its answer)`. `revision` is the log index of the write. `version` counts writes to the key, so a write applied twice would be visible.

## A write, with the leader dying before it can answer

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Node A (leader, term 1)
    participant B as Node B
    participant D as Node C
    C->>A: PUT invoice=paid (client shop, request 7)
    A->>A: append entry 5, flush
    par
        A->>B: AppendEntries(5)
        B->>B: append, flush
        B-->>A: stored up to 5
    and
        A->>D: AppendEntries(5)
        D->>D: append, flush
    end
    A->>A: majority reached: commit and apply
    Note over A: killed before it replies
    B->>B: no heartbeat: stand for term 2, flush vote
    B->>D: RequestVote(term 2, last entry 5)
    D->>D: flush vote
    D-->>B: granted
    B->>D: AppendEntries(6: no-op of term 2)
    D-->>B: stored up to 6
    B->>B: commit 5 and 6, apply both
    C->>B: PUT invoice=paid (client shop, request 7)
    Note over B,D: logged as entry 7, recognised, not applied again
    B-->>C: 200, revision 5, replayed
```

## What happens when

| Event | Behaviour |
|---|---|
| Leader dies | Followers wait 600 to 1200 ms, then one is elected. Writes in progress are repeated by the client. |
| Follower dies | No interruption. When it returns, the leader finds where the logs diverge and sends the rest. |
| Two of three die | The last node answers 503 or 504 to reads and writes. |
| Leader is cut off | It steps down after 1200 ms without a majority. Until then its reads and writes cannot complete. |
| Crash in the middle of a disk write | The unfinished frame is cut off at start-up. It was never acknowledged. |
| Damage in the middle of the log | The node refuses to start. |
| Disk write fails | The node stops, because it no longer knows what is stored. |
| Request times out | 504. The client repeats it with the same request number. |

## Trade-offs

- **Safety over availability.** Without a majority there are no answers at all.
- **One thread per node.** Easy to reason about and to simulate; limits throughput to what one thread and one disk can do. Writes that arrive during a flush share the next one, which recovers most of that.
- **HTTP and JSON between nodes.** Easy to inspect; a binary protocol over one connection would be faster.

## Limits

- No snapshots. The log, memory use and start-up time grow with every write.
- Membership is fixed in configuration.
- No authentication or encryption between nodes or for clients. Use on a trusted network only.
- One record per client id is kept forever.
- No pre-vote: a node returning from a partition can force one unnecessary election.
- No limit on queued requests, so overload shows as rising latency and timeouts.
- On Linux the directory entry of a brand-new log file is not flushed separately. A power cut in the first moments of a node's life could lose the file.

## At 100 times the scale

1. Snapshots first, with the log cut behind them.
2. Split keys over many Raft groups, since one group can never write faster than one leader's disk.
3. Batch heartbeats of all groups that share a pair of machines.
4. Move log writing to its own thread so heartbeats do not wait for the disk, and let the leader send entries while its own flush is running.
5. Leases or follower reads for read-heavy load, with the clock assumption written down.
6. Pre-vote, membership changes, mutual TLS between nodes, and metrics for commit latency and elections.
