# 3. Reads confirm leadership with a heartbeat round

**Context.** A leader that has been cut off does not know that it was replaced. If it answers reads from memory it can return a value that has since been overwritten. This is the stale read users of simpler Raft demos run into.

**Decision.** Only the leader answers reads. For each batch of reads it notes the commit index, sends a numbered round of heartbeats and waits until a majority has answered that round. Then it waits until it has applied everything up to the noted index. A new leader also waits for the no-op that opens its term, because until then it does not know which older entries are committed.

**Alternatives.**
- *Send reads through the log.* Correct and simple, but every read costs a disk flush on a majority.
- *Leader lease.* No round trip, but correctness then depends on clocks that run at nearly the same speed.
- *Read from any node.* Fast and stale.

**Consequences.**
- A read costs one network round trip and no disk write. Reads that arrive together share a round.
- Without a majority, reads fail. This is intended.
- The round number needs care. An answer must name the term of the request it answers, otherwise a refusal of an old message can pass for support. The simulator found exactly that bug in the first version.
