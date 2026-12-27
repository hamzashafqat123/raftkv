# 1. Keep the consensus code free of I/O and threads

**Context.** Raft bugs hide in rare orders of events: a message from an old term, a crash between two writes, a vote that arrives late. Tests that start real servers and sleep almost never hit those orders, and cannot repeat them when they do.

**Decision.** `RaftNode` is a plain object with four inputs: a tick, a message, a proposal and a read. The clock, random numbers, network and disk are interfaces passed to the constructor. Messages are one-way; there is no call that waits for a reply. The real node runs it on one dedicated thread that takes work from a queue. The simulator runs it on virtual time.

**Alternatives.**
- *Async methods and locks inside the algorithm.* Closer to how the paper describes RPCs, but the .NET scheduler would decide the order of events, so a failure could not be replayed.
- *An existing Raft library.* The right choice for a product. It would defeat the purpose here.

**Consequences.**
- The simulator runs the same `KvServer` class as production mode, and one seed always gives the same run.
- There are no locks to get wrong in the algorithm.
- One thread does everything, including waiting for the disk. A slow flush delays heartbeats too, so election timeouts must be well above flush time.
