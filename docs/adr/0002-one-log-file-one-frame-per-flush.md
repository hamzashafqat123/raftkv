# 2. One append-only file, one checksummed frame per flush

**Context.** A node may answer only after its term, vote and entries are safe on disk. It must also start again after a crash in the middle of a write. The hard part is telling two kinds of damage apart: a write that never finished, which can be dropped, and damage to data already acknowledged, which cannot.

**Decision.** Everything goes into `raft.wal`. Each storage call writes exactly one frame (length, checksum of the length, checksum of the payload, payload) and flushes it before the next frame starts. At start-up, if a frame is bad:
- nothing valid after it: the write never finished, so cut it off;
- a valid frame after it: it had been flushed and is now damaged, so refuse to start.

Entries that replace a conflicting tail are written as normal appends. On reading, an index seen twice replaces the earlier entry and everything after it, so there is no separate delete step to crash in the middle of. Checksums start from a random number stored in the file, so bytes a client stored cannot look like a frame.

**Alternatives.**
- *Separate files for the vote and the log.* Two flushes and an ordering between them to reason about.
- *SQLite.* Reliable, but it hides the part this project is meant to show.
- *Always cut at the first bad frame.* Simple, and it silently drops acknowledged writes when the damage is in the middle.

**Consequences.**
- If the very last frame was flushed and later damaged, it looks unfinished and is dropped. The checksum cannot tell the difference.
- The file only grows. Without snapshots, start-up time grows with it.
- After a failed write the node stops. It does not retry, because it no longer knows what is on disk.
