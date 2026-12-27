# RaftKV

A replicated key-value store that keeps working when a node dies, with Raft implemented from the paper in C# / .NET 8.

[![CI](https://github.com/hamzashafqat123/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/hamzashafqat123/raftkv/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-0e4f4a.svg)](LICENSE)

![Demo page: node 2 stopped, node 3 leading a new term](docs/screenshot.png)

This is an educational implementation. It is tested hard, but it has not run in production and leaves out features a product would need (see [Limits](#limits)).

Author: Hamza Shafqat · https://hamza-shafqat.pages.dev

## What it does

- Keeps the same data on three nodes and answers as long as two of them are alive.
- Elects a new leader when the current one dies. No operator is needed.
- Never loses a write it has acknowledged while a majority survives.
- Applies a retried write once, even if the retry goes to a different leader.
- Never returns stale data from a read. Without a majority it refuses to answer.

## Why it's interesting

- **The algorithm does no I/O.** [`RaftNode.cs`](src/RaftKv.Core/Raft/RaftNode.cs) is a plain object: time, random numbers, network and disk are passed in. That makes every run repeatable.
- **A simulator runs whole clusters on virtual time.** It loses, delays, repeats and reorders messages, splits the network, freezes nodes and crashes them in the middle of a disk write. It checks the safety properties after every step and prints the seed if one breaks.
- **It found a real bug in my first version.** A node that led term 5, lost it, and then led term 6 could take a refusal of its old message as support for its new term, and so answer a read with stale data. It appeared in 1 of 5,000 schedules. The fix is one field in the reply, and a unit test now covers it.
- **Running on Linux found another.** Windows refused a second process on the same log file, but Linux let it in, because .NET only enforces some sharing modes there. A test caught it in CI, and a separate lock file now protects the log on both.
- **The log file knows the difference between "never finished" and "damaged".** An unfinished last write is cut off. Damage to earlier data stops the node, because starting would mean forgetting acknowledged writes.
- **Reads cost no disk write.** The leader proves it is still leader with one round of heartbeats, shared by all reads that arrive together.

## Architecture

```mermaid
flowchart LR
    client[Client] -- "PUT / GET / DELETE" --> A
    subgraph A[Node 1, leader]
        http1[HTTP API] --> loop1[One Raft thread]
        loop1 --> core1[RaftKv.Core]
        core1 --> wal1[(raft.wal)]
    end
    subgraph B[Node 2]
        core2[RaftKv.Core] --> wal2[(raft.wal)]
    end
    subgraph C[Node 3]
        core3[RaftKv.Core] --> wal3[(raft.wal)]
    end
    core1 -- AppendEntries --> core2
    core1 -- AppendEntries --> core3
```

A write goes to the leader, which adds it to its log and sends it to the others. Each node flushes it to disk before it confirms. Once a majority has confirmed, the leader applies the write and answers the client. A follower sends clients to the leader with a 307 redirect.

[docs/DESIGN.md](docs/DESIGN.md) is a one-page tour with a sequence diagram of a leader dying mid-write. The decisions are in [docs/adr](docs/adr).

## How I know it works

| Guarantee | Test |
|---|---|
| Election safety, log matching, leader completeness, state machine safety | `SimulationTests` runs 1,000 random schedules of 3 or 5 nodes on every test run |
| Acknowledged writes survive, are applied once, and reads are linearizable | Same schedules, checked against a separate simple model of the store |
| The same holds for real processes, sockets and files | `LeaderFailureTests` kills the leader's process three times while six clients write |
| A torn write is recovered | `WriteAheadLogTests` cuts the file at every byte of the last write |

**Longer runs.** 200,000 schedules ran without a failure on the current code: 1,285,349 elections, 1,368,346 crashes, 6,321,116 acknowledged writes and 4,214,492 reads. The five process tests passed 10 times in a row, and twice more with every CPU thread kept busy while random nodes were frozen for up to 3 seconds. This is strong evidence, not a proof.

**Breaking it on purpose.** `scripts/mutation-check.ps1` copies the source to a temporary folder, breaks one rule at a time and runs the tests. All 12 changes were caught, each by at least one unit test and at least one of 10,000 simulated schedules:

| Rule removed | Schedules that failed | First property broken |
|---|---|---|
| Follower stores entries before confirming them | 10,000 | Durability |
| Commit needs a full majority | 9,984 | Durability |
| Repeated requests are recognised | 9,602 | Exactly once |
| Vote only for an up-to-date log | 7,778 | Leader completeness |
| Follower checks the previous entry | 3,105 | Log matching |
| Late copies of old requests are ignored | 1,208 | Exactly once |
| New leader waits for its no-op before reading | 770 | Linearizability |
| Follower commits only what the message proved | 524 | State machine safety |
| Reads wait for a heartbeat round | 8 | Linearizability |
| The vote is saved to disk | 2 | Election safety |
| Older terms are not committed by counting copies | 1 | Leader completeness |
| An answer must belong to the current term | 1 | Linearizability |

The last rows show why the number of schedules matters, and why the rare cases also have a direct unit test. Two more tests give the simulator a disk that breaks its promises and check that it notices.

## Benchmark

Three node processes and the clients on one laptop (Intel i5-8250U, 4 cores / 8 threads, 8 GB RAM, Windows 11), 8 seconds per step. Every write is flushed to disk on a majority before it is acknowledged.

```
dotnet run --project src/RaftKv.Demo -c Release -- bench
```

| Operation | Clients | Per second | Median | 99th percentile |
|---|---|---|---|---|
| Write | 1 | 143 | 4.8 ms | 36.4 ms |
| Write | 8 | 943 | 6.8 ms | 35.0 ms |
| Write | 32 | 4,241 | 6.7 ms | 19.2 ms |
| Read | 1 | 750 | 1.0 ms | 6.0 ms |
| Read | 8 | 2,509 | 1.7 ms | 33.3 ms |
| Read | 32 | 5,037 | 3.9 ms | 42.7 ms |

Write throughput grows with clients because writes that wait for the disk share the next flush. From killing the leader to the next acknowledged write, over 10 kills: 694 ms at best, 934 ms median, 1,161 ms at worst. The election timeout is 600 to 1,200 ms.

This is one run on a laptop that was also doing other work. An earlier, quieter run gave 5,177 writes per second with 32 clients. Nodes on separate machines would add network time.

## Tech stack

C# 12, .NET 8, ASP.NET Core minimal APIs, Swagger, xUnit. No Raft library and no database. `RaftKv.Core` has no dependencies at all.

## API overview

Swagger UI is at `/swagger` on every node.

| Method | Path | Purpose |
|---|---|---|
| PUT | `/kv/{key}` | Write `{"value": "..."}`. 200 means it is on a majority of disks. |
| GET | `/kv/{key}` | Linearizable read. |
| DELETE | `/kv/{key}` | Delete. Deleting a missing key succeeds. |
| GET | `/status?tail=12` | This node's role, term, commit index and the end of its log. |
| GET | `/health` | The process is up. |

To make a write safe to repeat, send `X-Client-Id` (any string unique to the client) and `X-Request-Id` (a number that goes up by one per write). Each client id may have one write in progress at a time. `RaftKv.Client` does this for you.

| Answer | Meaning |
|---|---|
| 307 | Not the leader. `Location` has the leader's address. |
| 409 | A newer request from this client was already applied, so this one was ignored. |
| 503 | No leader right now, or leadership was lost while writing. |
| 504 | No majority answered in time. Repeat the request with the same ids. |

Errors are `application/problem+json`.

## Run locally

Needs the .NET 8 SDK and nothing else. From this folder in PowerShell:

```powershell
dotnet run --project src/RaftKv.Demo -c Release
```

This starts three nodes on ports 8206, 8216 and 8226, writes a few example keys and serves the demo page at http://127.0.0.1:8236. Press "Start writing", stop the leader, and watch the other two carry on. Ctrl+C stops everything. Node data and logs are kept in `src/RaftKv.Demo/data/demo`; delete that folder to start fresh.

With the demo running, in a second window:

```powershell
Invoke-RestMethod http://127.0.0.1:8206/status
Invoke-RestMethod http://127.0.0.1:8236/api/kv/city:lahore
```

## Run tests

```powershell
dotnet test RaftKv.sln -c Release
```

More simulated schedules, and replaying a single one:

```powershell
dotnet run --project src/RaftKv.Simulator -c Release -- --seeds 10000
dotnet run --project src/RaftKv.Simulator -c Release -- --start 42 --seeds 1
```

The mutation check takes about ten minutes:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\mutation-check.ps1
```

## Run with Docker

```powershell
docker compose up --build
docker compose kill node1
```

The nodes listen on the same three ports. The demo page is not included, because it starts and stops local processes.

## Project structure

```
src/RaftKv.Core        Raft and the key-value state machine. No I/O, no dependencies.
src/RaftKv.Node        One node: write-ahead log, HTTP transport, client API.
src/RaftKv.Client      Client that finds the leader and retries safely.
src/RaftKv.Simulator   Virtual cluster, fault injection and safety checker.
src/RaftKv.Demo        Starts three local nodes. Demo page and benchmark.
tests/                 Unit and simulation tests; tests with real processes.
scripts/               Mutation check.
docs/                  Design notes and decision records.
```

## Limits

- No snapshots: the log, memory use and start-up time grow with every write.
- The set of nodes is fixed in configuration.
- No authentication or encryption, for clients or between nodes. Keep it on a trusted network.
- One small record per client id is kept forever.
- If the very last write in a log file is damaged after it was flushed, it cannot be told apart from an unfinished one and is dropped on that node.
- Keys have at most 256 characters and no slash; values at most 65,536 characters.

## What I'd add next

Snapshots, then pre-vote (so a returning node cannot force an election), then membership changes.

## Prior art

- Diego Ongaro and John Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf). The algorithm. Figure 2 is the source of the rules, section 8 of client request numbers and safe reads.
- Diego Ongaro's [thesis](https://github.com/ongardie/dissertation), including its list of errata. The read method here is from section 6.4. The errata concern membership changes and pipelining, which this project leaves out.
- Jon Gjengset, [Students' Guide to Raft](https://thesquareplanet.com/blog/students-guide-to-raft/). I used its list of common mistakes as a checklist, and most of them have a named test here.
- [hraftd](https://github.com/otoolep/hraftd) by Philip O'Toole, a small Go store built on HashiCorp's Raft library. From its README and issues I took the questions users run into: followers returning stale reads, writes sent to a follower failing, and knowing when a write is really committed. This project differs in that Raft itself is written here, only a confirmed leader answers reads, followers redirect, and retries are recognised. No code was copied from it.
