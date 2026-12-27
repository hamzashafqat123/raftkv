# 4. Recognise repeated writes in the replicated state

**Context.** If the leader dies after committing a write but before replying, the client has to ask again. The new leader would then log and apply the same write a second time.

**Decision.** A client sends an id and a number that goes up by one per write. Both are stored in the log entry. While applying entries, each node remembers the newest number per client and the answer it gave. The same number again returns the stored answer; a lower number is ignored and reported as superseded.

**Alternatives.**
- *Check in the HTTP layer.* That memory lives on one node and dies with it, which is when it is needed.
- *Make all writes harmless to repeat.* A put looks harmless, but a late copy of an old put can overwrite a newer value.
- *Remember every request id.* Lets a client send writes in parallel, but memory grows with every write.

**Consequences.**
- The duplicate is still in the log; it just has no effect.
- A client can have one write in progress at a time. Parallel writers use separate client ids.
- One small record per client is kept forever. Expiring them safely needs an agreed clock in the log.
- Requests without an id are accepted and are not protected.
