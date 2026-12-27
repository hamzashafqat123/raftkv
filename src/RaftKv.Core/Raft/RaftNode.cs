namespace RaftKv.Core.Raft;

/// <summary>
/// One Raft server (sections 5 and 8 of the paper) as a deterministic state machine.
///
/// It does nothing on its own: the host calls <see cref="Tick"/>, <see cref="Receive"/>, <see cref="Propose"/> and
/// <see cref="RequestRead"/> from one thread at a time. The same inputs always give the same outputs, which is what
/// lets the simulator replay a failure from its seed.
///
/// Ordering rule used throughout: write to storage first, then change memory, then send.
/// </summary>
public sealed class RaftNode
{
    private readonly RaftOptions _options;
    private readonly IRaftStorage _storage;
    private readonly IRaftTransport _transport;
    private readonly IClock _clock;
    private readonly IRandom _random;
    private readonly IRaftApplication _application;
    private readonly RaftLog _log;
    private readonly Dictionary<int, PeerProgress> _peers;
    private readonly HashSet<int> _votes = [];
    private readonly Queue<PendingRead> _reads = new();

    private long _electionDeadline;
    private long _nextHeartbeat;
    private long _termStartIndex;
    private long _round;

    public RaftNode(
        int id,
        IEnumerable<int> clusterIds,
        RaftOptions options,
        IRaftStorage storage,
        IRaftTransport transport,
        IClock clock,
        IRandom random,
        IRaftApplication application)
    {
        Id = id;
        _options = options;
        _storage = storage;
        _transport = transport;
        _clock = clock;
        _random = random;
        _application = application;
        _peers = clusterIds.Where(peer => peer != id).ToDictionary(peer => peer, _ => new PeerProgress());

        var saved = storage.Load();
        Term = saved.Term;
        VotedFor = saved.VotedFor;
        _log = new RaftLog(saved.Entries);
        ResetElectionDeadline();
    }

    public int Id { get; }

    public RaftRole Role { get; private set; } = RaftRole.Follower;

    public long Term { get; private set; }

    public int? VotedFor { get; private set; }

    /// <summary>The leader of the current term, if this node has heard from one.</summary>
    public int? LeaderId { get; private set; }

    public long CommitIndex { get; private set; }

    public long LastApplied { get; private set; }

    public long LastLogIndex => _log.LastIndex;

    public int Majority => ((_peers.Count + 1) / 2) + 1;

    public LogEntry EntryAt(long index) => _log[index];

    /// <summary>The highest index each other node is known to hold. Only meaningful on a leader.</summary>
    public IReadOnlyDictionary<int, long> MatchIndexes => _peers.ToDictionary(p => p.Key, p => p.Value.Match);

    // ---------------------------------------------------------------- inputs

    /// <summary>Call often (every 10 to 20 ms). Drives elections, heartbeats and the leader's check that it still has a majority.</summary>
    public void Tick()
    {
        var now = _clock.NowMs;
        if (Role != RaftRole.Leader)
        {
            if (now >= _electionDeadline)
            {
                StartElection();
            }

            return;
        }

        if (now - LastQuorumContact(now) > _options.ElectionTimeoutMaxMs)
        {
            // Cut off from the majority. Nothing unsafe would happen if we stayed, but clients would hang here
            // instead of looking for the leader on the other side.
            BecomeFollower(leader: null);
            return;
        }

        if (now >= _nextHeartbeat)
        {
            Heartbeat();
        }
    }

    public void Receive(RaftMessage message)
    {
        if (!_peers.ContainsKey(message.From))
        {
            return;
        }

        if (message.Term > Term)
        {
            // Persist before acting: this node must never again take part in an older term.
            SaveTermAndVote(message.Term, votedFor: null);
            BecomeFollower(leader: null);
        }

        switch (message)
        {
            case RequestVote m:
                OnRequestVote(m);
                break;
            case RequestVoteReply m:
                OnRequestVoteReply(m);
                break;
            case AppendEntries m:
                OnAppendEntries(m);
                break;
            case AppendEntriesReply m:
                OnAppendEntriesReply(m);
                break;
        }
    }

    /// <summary>
    /// Appends commands to the log with one storage write. Returns the index of the first one, or null if this node
    /// is not the leader. A command is committed only when <see cref="IRaftApplication.Apply"/> is called with an
    /// entry at that index and with the term it was proposed in.
    /// </summary>
    public long? Propose(IReadOnlyList<byte[]> commands)
    {
        if (Role != RaftRole.Leader || commands.Count == 0)
        {
            return null;
        }

        var first = _log.LastIndex + 1;
        AppendToOwnLog([.. commands.Select((data, i) => new LogEntry(first + i, Term, data))]);
        foreach (var (id, peer) in _peers)
        {
            if (!peer.HasEntriesInFlight)
            {
                SendAppend(id, peer);
            }
        }

        return first;
    }

    /// <summary>
    /// Starts linearizable reads (the ReadIndex method, section 6.4 of Ongaro's thesis) without writing to the log.
    /// Returns false if this node is not the leader.
    /// </summary>
    public bool RequestRead(IReadOnlyList<long> readIds)
    {
        if (Role != RaftRole.Leader)
        {
            return false;
        }

        // Until its own no-op commits, a new leader does not know which older entries are committed. Every entry that
        // was ever acknowledged sits below that no-op, so waiting for it is enough.
        var readIndex = Math.Max(CommitIndex, _termStartIndex);
        _round++;
        foreach (var id in readIds)
        {
            _reads.Enqueue(new PendingRead(id, readIndex, _round));
        }

        foreach (var (id, peer) in _peers)
        {
            SendAppend(id, peer, withEntries: !peer.HasEntriesInFlight);
        }

        return true;
    }

    /// <summary>
    /// Commits and answers whatever is already possible without another message. The host calls this after
    /// <see cref="Propose"/> and <see cref="RequestRead"/>; it only matters for a cluster of one, where no reply
    /// will ever arrive to trigger it.
    /// </summary>
    public void Settle()
    {
        if (Role == RaftRole.Leader)
        {
            AdvanceCommitIndex();
            CompleteReads();
        }
    }

    // ---------------------------------------------------------------- elections (5.2, 5.4.1)

    private void StartElection()
    {
        SaveTermAndVote(Term + 1, votedFor: Id);
        Role = RaftRole.Candidate;
        LeaderId = null;
        ResetElectionDeadline();
        _votes.Clear();
        _votes.Add(Id);

        if (_votes.Count >= Majority)
        {
            BecomeLeader();
            return;
        }

        foreach (var peer in _peers.Keys)
        {
            _transport.Send(peer, new RequestVote(Id, Term, _log.LastIndex, _log.LastTerm));
        }
    }

    private void OnRequestVote(RequestVote m)
    {
        var grant = m.Term == Term
            && (VotedFor is null || VotedFor == m.From)
            && CandidateIsUpToDate(m);

        if (grant)
        {
            if (VotedFor is null)
            {
                SaveTermAndVote(Term, votedFor: m.From);
            }

            ResetElectionDeadline();
        }

        _transport.Send(m.From, new RequestVoteReply(Id, Term, grant));
    }

    /// <summary>
    /// The election restriction: only a candidate whose log covers everything this voter has may win its vote.
    /// Any committed entry is on a majority, so a candidate missing it cannot collect a majority of votes.
    /// </summary>
    private bool CandidateIsUpToDate(RequestVote m) =>
        m.LastLogTerm > _log.LastTerm
        || (m.LastLogTerm == _log.LastTerm && m.LastLogIndex >= _log.LastIndex);

    private void OnRequestVoteReply(RequestVoteReply m)
    {
        if (Role != RaftRole.Candidate || m.Term != Term || !m.Granted)
        {
            return;
        }

        _votes.Add(m.From);
        if (_votes.Count >= Majority)
        {
            BecomeLeader();
        }
    }

    private void BecomeLeader()
    {
        // Entries from older terms cannot be committed by counting copies (5.4.2). This no-op belongs to the new
        // term, and once it commits everything before it is committed too.
        _termStartIndex = _log.LastIndex + 1;
        AppendToOwnLog([new LogEntry(_termStartIndex, Term, [])]);

        Role = RaftRole.Leader;
        LeaderId = Id;
        _round = 0;
        foreach (var peer in _peers.Values)
        {
            peer.Reset(nextIndex: _termStartIndex, now: _clock.NowMs);
        }

        Heartbeat();
        AdvanceCommitIndex();
    }

    private void BecomeFollower(int? leader)
    {
        var wasLeader = Role == RaftRole.Leader;
        Role = RaftRole.Follower;
        LeaderId = leader;
        if (wasLeader)
        {
            ResetElectionDeadline();
            _reads.Clear();
            _application.LeadershipLost();
        }
    }

    // ---------------------------------------------------------------- replication, follower side (5.3)

    private void OnAppendEntries(AppendEntries m)
    {
        if (m.Term < Term)
        {
            Reject(m, conflictTerm: 0, conflictIndex: 0);
            return;
        }

        if (Role == RaftRole.Leader)
        {
            throw new RaftSafetyException($"Nodes {Id} and {m.From} both lead term {Term}.");
        }

        BecomeFollower(leader: m.From);
        ResetElectionDeadline();

        if (m.PrevLogIndex > _log.LastIndex)
        {
            Reject(m, conflictTerm: 0, conflictIndex: _log.LastIndex + 1);
            return;
        }

        if (_log.TermAt(m.PrevLogIndex) != m.PrevLogTerm)
        {
            Reject(m, _log.TermAt(m.PrevLogIndex), _log.FirstIndexOfTermEndingAt(m.PrevLogIndex));
            return;
        }

        StoreNewEntries(m.Entries);

        // Only up to what this message vouched for: anything after it may still differ from the leader.
        var lastVerified = m.PrevLogIndex + m.Entries.Count;
        CommitUpTo(Math.Min(m.LeaderCommit, lastVerified));

        _transport.Send(
            m.From,
            new AppendEntriesReply(Id, Term, m.Term, Success: true, m.PrevLogIndex, lastVerified, 0, 0, m.Round));
    }

    /// <summary>
    /// Skips entries we already have and writes the rest. The log is cut only at a real conflict, because an old,
    /// shorter message can arrive after a newer one and must not remove what the newer one added.
    /// </summary>
    private void StoreNewEntries(IReadOnlyList<LogEntry> entries)
    {
        var known = 0;
        while (known < entries.Count
            && entries[known].Index <= _log.LastIndex
            && _log.TermAt(entries[known].Index) == entries[known].Term)
        {
            known++;
        }

        if (known == entries.Count)
        {
            return;
        }

        if (entries[known].Index <= CommitIndex)
        {
            throw new RaftSafetyException($"Node {Id} was asked to replace committed entry {entries[known].Index}.");
        }

        var fresh = entries.Skip(known).ToList();
        _storage.WriteEntries(fresh);
        _log.Write(fresh);
    }

    private void Reject(AppendEntries m, long conflictTerm, long conflictIndex) =>
        _transport.Send(
            m.From,
            new AppendEntriesReply(
                Id, Term, m.Term, Success: false, m.PrevLogIndex, 0, conflictTerm, conflictIndex, m.Round));

    // ---------------------------------------------------------------- replication, leader side (5.3, 5.4.2)

    private void Heartbeat()
    {
        _nextHeartbeat = _clock.NowMs + _options.HeartbeatIntervalMs;
        foreach (var (id, peer) in _peers)
        {
            // Resends anything unacknowledged, so a lost message costs at most one heartbeat interval.
            SendAppend(id, peer);
        }
    }

    private void SendAppend(int id, PeerProgress peer, bool withEntries = true)
    {
        var prev = peer.Next - 1;
        var entries = withEntries
            ? _log.Slice(peer.Next, _options.MaxEntriesPerAppend, _options.MaxBytesPerAppend)
            : [];
        if (entries.Count > 0)
        {
            peer.InFlightTo = entries[^1].Index;
        }

        _transport.Send(id, new AppendEntries(Id, Term, prev, _log.TermAt(prev), entries, CommitIndex, _round));
    }

    private void OnAppendEntriesReply(AppendEntriesReply m)
    {
        if (Role != RaftRole.Leader || m.Term != Term || m.LeaderTerm != Term)
        {
            return;
        }

        // Even a rejection confirms that the follower still accepts us as leader of this term.
        var peer = _peers[m.From];
        peer.LastContact = _clock.NowMs;
        peer.AckedRound = Math.Max(peer.AckedRound, m.Round);

        if (m.Success)
        {
            peer.Match = Math.Max(peer.Match, m.MatchIndex);
            peer.Next = Math.Max(peer.Next, peer.Match + 1);
            if (peer.Match >= peer.InFlightTo)
            {
                peer.InFlightTo = 0;
            }

            AdvanceCommitIndex();
            if (peer.Next <= _log.LastIndex && !peer.HasEntriesInFlight)
            {
                SendAppend(m.From, peer);
            }
        }
        else if (m.PrevLogIndex == peer.Next - 1)
        {
            peer.Next = Math.Max(peer.Match + 1, NextIndexAfterConflict(m));
            peer.InFlightTo = 0;
            SendAppend(m.From, peer);
        }

        CompleteReads();
    }

    /// <summary>Steps back a whole term at a time instead of one entry at a time (end of section 5.3).</summary>
    private long NextIndexAfterConflict(AppendEntriesReply m)
    {
        if (m.ConflictTerm == 0)
        {
            return m.ConflictIndex;
        }

        var shared = _log.LastIndexOfTerm(m.ConflictTerm, upTo: m.PrevLogIndex - 1);
        return shared > 0 ? shared + 1 : m.ConflictIndex;
    }

    private void AppendToOwnLog(IReadOnlyList<LogEntry> entries)
    {
        _storage.WriteEntries(entries);
        _log.Write(entries);
    }

    /// <summary>
    /// Commits the highest index stored on a majority, but only if that entry is from the current term. An older
    /// entry on a majority can still be overwritten by a later leader (Figure 8 of the paper).
    /// </summary>
    private void AdvanceCommitIndex()
    {
        var onMajority = MajorityValue(peer => peer.Match, own: _log.LastIndex);
        if (onMajority > CommitIndex && _log.TermAt(onMajority) == Term)
        {
            CommitUpTo(onMajority);
        }
    }

    // ---------------------------------------------------------------- commit, apply, reads

    private void CommitUpTo(long index)
    {
        CommitIndex = Math.Max(CommitIndex, index);
        while (LastApplied < CommitIndex)
        {
            LastApplied++;
            _application.Apply(_log[LastApplied]);
        }
    }

    /// <summary>
    /// A read may be answered when a majority has confirmed our leadership in a round that began after the read
    /// arrived, and local state has caught up with the commit index of that moment.
    /// </summary>
    private void CompleteReads()
    {
        if (_reads.Count == 0)
        {
            return;
        }

        var confirmed = MajorityValue(peer => peer.AckedRound, own: _round);
        while (_reads.TryPeek(out var read) && read.Round <= confirmed && read.ReadIndex <= LastApplied)
        {
            _reads.Dequeue();
            _application.ReadReady(read.Id);
        }
    }

    private long LastQuorumContact(long now) => MajorityValue(peer => peer.LastContact, own: now);

    /// <summary>The highest value that a majority of the cluster (this node included) has reached.</summary>
    private long MajorityValue(Func<PeerProgress, long> value, long own) =>
        _peers.Values.Select(value).Append(own).OrderDescending().ElementAt(Majority - 1);

    private void SaveTermAndVote(long term, int? votedFor)
    {
        _storage.SaveTermAndVote(term, votedFor);
        Term = term;
        VotedFor = votedFor;
    }

    private void ResetElectionDeadline() =>
        _electionDeadline = _clock.NowMs + _random.Next(_options.ElectionTimeoutMinMs, _options.ElectionTimeoutMaxMs);

    private readonly record struct PendingRead(long Id, long ReadIndex, long Round);

    /// <summary>What a leader tracks about one other node.</summary>
    private sealed class PeerProgress
    {
        /// <summary>First index to send next. A guess that rejections correct.</summary>
        public long Next { get; set; } = 1;

        /// <summary>Highest index known to be on the peer's disk. Never a guess.</summary>
        public long Match { get; set; }

        /// <summary>Last index of an unacknowledged batch, or 0. Stops every proposal from resending the same tail.</summary>
        public long InFlightTo { get; set; }

        public long AckedRound { get; set; }

        public long LastContact { get; set; }

        public bool HasEntriesInFlight => InFlightTo > 0;

        public void Reset(long nextIndex, long now)
        {
            Next = nextIndex;
            Match = 0;
            InFlightTo = 0;
            AckedRound = 0;
            LastContact = now;
        }
    }
}
