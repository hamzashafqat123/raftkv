namespace RaftKv.Core.Raft;

/// <summary>
/// The two RPCs of the paper, modelled as four one-way messages. A lost reply and a lost request look the same.
/// </summary>
public abstract record RaftMessage(int From, long Term);

public sealed record RequestVote(int From, long Term, long LastLogIndex, long LastLogTerm)
    : RaftMessage(From, Term);

public sealed record RequestVoteReply(int From, long Term, bool Granted)
    : RaftMessage(From, Term);

/// <param name="Round">Confirmation round. A follower echoes it, which proves the leader was still leader after that round began.</param>
public sealed record AppendEntries(
    int From,
    long Term,
    long PrevLogIndex,
    long PrevLogTerm,
    IReadOnlyList<LogEntry> Entries,
    long LeaderCommit,
    long Round) : RaftMessage(From, Term);

/// <param name="LeaderTerm">
/// Term of the request this answers. It differs from Term when a request from an older term is refused. Without it, a
/// node that led term 5 and now leads term 6 could take a refusal of its old message as support for its new term.
/// </param>
/// <param name="PrevLogIndex">Echo of the request, so the leader can ignore a rejection it has already acted on.</param>
/// <param name="MatchIndex">On success, the last index known to match the leader and to be on this follower's disk.</param>
/// <param name="ConflictTerm">On rejection, the term of the follower's entry at PrevLogIndex, or 0 if its log is too short.</param>
/// <param name="ConflictIndex">On rejection, the first index of ConflictTerm, or the end of the log plus one.</param>
public sealed record AppendEntriesReply(
    int From,
    long Term,
    long LeaderTerm,
    bool Success,
    long PrevLogIndex,
    long MatchIndex,
    long ConflictTerm,
    long ConflictIndex,
    long Round) : RaftMessage(From, Term);
