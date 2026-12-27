using RaftKv.Core.Raft;
using static RaftKv.Tests.ScriptedNode;

namespace RaftKv.Tests;

public sealed class RaftNodeTests
{
    // ---------------------------------------------------------------- elections

    [Fact]
    public void Votes_once_per_term_even_after_a_restart()
    {
        var node = new ScriptedNode();
        node.Node.Receive(new RequestVote(2, 5, 0, 0));
        Assert.True(node.LastSent<RequestVoteReply>().Granted);

        node.Restart();
        node.Node.Receive(new RequestVote(3, 5, 0, 0));
        Assert.False(node.LastSent<RequestVoteReply>().Granted);

        // Repeating the question to the node we voted for must give the same answer.
        node.Node.Receive(new RequestVote(2, 5, 0, 0));
        Assert.True(node.LastSent<RequestVoteReply>().Granted);
    }

    [Fact]
    public void A_vote_is_on_disk_before_it_is_sent()
    {
        var node = new ScriptedNode();
        node.Node.Receive(new RequestVote(2, 1, 0, 0));
        Assert.Equal(["save term 1 vote ", "save term 1 vote 2", "send RequestVoteReply to 2"], node.Journal);
    }

    [Theory]
    [InlineData(1, 9, false)] // longer log, but an older last term
    [InlineData(2, 2, false)] // same last term, shorter
    [InlineData(2, 3, true)] // identical
    [InlineData(3, 1, true)] // shorter, but a newer last term
    public void Votes_only_for_a_log_at_least_as_up_to_date(long lastTerm, long lastIndex, bool granted)
    {
        var node = new ScriptedNode(term: 2, logTerms: [1, 2, 2]);
        node.Node.Receive(new RequestVote(2, 4, lastIndex, lastTerm));
        Assert.Equal(granted, node.LastSent<RequestVoteReply>().Granted);
    }

    [Fact]
    public void A_refused_vote_request_does_not_postpone_the_nodes_own_election()
    {
        var node = new ScriptedNode(term: 2, logTerms: [2]);
        node.Advance(140);
        node.Node.Receive(new RequestVote(2, 3, 0, 0));
        node.Advance(10);
        Assert.Equal(RaftRole.Candidate, node.Node.Role);
    }

    [Fact]
    public void Votes_from_an_older_term_do_not_count()
    {
        var node = new ScriptedNode();
        node.Advance(1000);
        node.Advance(1000);
        Assert.Equal(2, node.Node.Term);
        node.Node.Receive(new RequestVoteReply(2, 1, Granted: true));
        Assert.Equal(RaftRole.Candidate, node.Node.Role);
    }

    [Fact]
    public void A_duplicated_vote_counts_once()
    {
        var node = new ScriptedNode(clusterSize: 5);
        node.Advance(1000);
        node.Node.Receive(new RequestVoteReply(2, 1, Granted: true));
        node.Node.Receive(new RequestVoteReply(2, 1, Granted: true));
        Assert.Equal(RaftRole.Candidate, node.Node.Role);
        node.Node.Receive(new RequestVoteReply(3, 1, Granted: true));
        Assert.Equal(RaftRole.Leader, node.Node.Role);
    }

    [Fact]
    public void A_leader_that_hears_a_newer_term_steps_down_and_says_so()
    {
        var node = new ScriptedNode();
        node.WinElection();
        node.Node.Receive(new AppendEntriesReply(2, 9, 1, false, 0, 0, 0, 0, 0));
        Assert.Equal((RaftRole.Follower, 9L), (node.Node.Role, node.Node.Term));
        Assert.Equal(1, node.LeadershipLosses);
    }

    [Fact]
    public void A_leader_cut_off_from_the_majority_steps_down()
    {
        var node = new ScriptedNode();
        node.WinElection();
        node.Advance(290);
        Assert.Equal(RaftRole.Leader, node.Node.Role);
        node.Advance(20);
        Assert.Equal((RaftRole.Follower, 1L), (node.Node.Role, node.Node.Term));
    }

    // ---------------------------------------------------------------- follower log

    [Fact]
    public void Entries_are_on_disk_before_they_are_acknowledged()
    {
        var node = new ScriptedNode(term: 1);
        node.Node.Receive(new AppendEntries(2, 1, 0, 0, [Entry(1, 1), Entry(2, 1)], 0, 0));
        Assert.Equal(["write 1..2", "send AppendEntriesReply to 2"], node.Journal);
        Assert.Equal(2, node.LastSent<AppendEntriesReply>().MatchIndex);
    }

    [Fact]
    public void A_late_shorter_message_does_not_remove_newer_entries()
    {
        var node = new ScriptedNode(term: 1);
        node.Node.Receive(new AppendEntries(2, 1, 0, 0, [Entry(1, 1), Entry(2, 1), Entry(3, 1)], 3, 0));
        node.Node.Receive(new AppendEntries(2, 1, 0, 0, [Entry(1, 1)], 0, 0));

        Assert.Equal([1L, 1L, 1L], node.DiskTerms);
        Assert.Equal(3, node.Node.CommitIndex);
        Assert.Equal(1, node.LastSent<AppendEntriesReply>().MatchIndex);
    }

    [Fact]
    public void A_conflicting_tail_is_replaced()
    {
        var node = new ScriptedNode(term: 2, logTerms: [1, 2, 2]);
        node.Node.Receive(new AppendEntries(2, 3, 1, 1, [Entry(2, 3)], 2, 0));
        Assert.Equal([1L, 3L], node.DiskTerms);
        Assert.Equal(2, node.Node.CommitIndex);
    }

    [Fact]
    public void Commits_only_what_the_message_proved_to_match()
    {
        // Entry 2 is a leftover from an old term. The leader has committed index 2, but a different entry.
        var node = new ScriptedNode(term: 2, logTerms: [1, 2]);
        node.Node.Receive(new AppendEntries(2, 3, 1, 1, [], LeaderCommit: 2, 0));
        Assert.Equal(1, node.Node.CommitIndex);
    }

    [Fact]
    public void An_empty_heartbeat_past_the_end_of_the_log_is_still_checked()
    {
        var node = new ScriptedNode(term: 1, logTerms: [1]);
        node.Node.Receive(new AppendEntries(2, 1, 4, 1, [], 4, 0));
        var reply = node.LastSent<AppendEntriesReply>();
        Assert.Equal((false, 2L), (reply.Success, reply.ConflictIndex));
        Assert.Equal(0, node.Node.CommitIndex);
    }

    [Fact]
    public void A_message_from_a_deposed_leader_changes_nothing()
    {
        var node = new ScriptedNode(term: 5, logTerms: [1]);
        node.Node.Receive(new AppendEntries(2, 4, 0, 0, [Entry(1, 4)], 1, 0));
        var reply = node.LastSent<AppendEntriesReply>();
        Assert.Equal((false, 5L), (reply.Success, reply.Term));
        Assert.Equal([1L], node.DiskTerms);
        Assert.Null(node.Node.LeaderId);
    }

    [Fact]
    public void A_node_asked_to_replace_a_committed_entry_stops()
    {
        var node = new ScriptedNode(term: 1);
        node.Node.Receive(new AppendEntries(2, 1, 0, 0, [Entry(1, 1)], 1, 0));
        Assert.Throws<RaftSafetyException>(() =>
            node.Node.Receive(new AppendEntries(3, 2, 0, 0, [Entry(1, 2)], 1, 0)));
    }

    // ---------------------------------------------------------------- leader

    [Fact]
    public void A_new_leader_starts_its_term_with_a_no_op()
    {
        var node = new ScriptedNode(term: 1, logTerms: [1]);
        node.WinElection();
        Assert.True(node.Node.EntryAt(2) is { IsNoOp: true, Term: 2 });
    }

    /// <summary>
    /// Figure 8 of the paper. Entry 2 (term 2) reaches a majority while the node leads term 4. It must not count as
    /// committed, because node 5 with a term-3 entry could still win and overwrite it.
    /// </summary>
    [Fact]
    public void An_entry_from_an_older_term_is_not_committed_by_counting_copies()
    {
        var node = new ScriptedNode(clusterSize: 5, term: 3, logTerms: [1, 2]);
        node.WinElection();
        Assert.Equal(4, node.Node.Term);

        node.Acknowledge(2, matchIndex: 2);
        node.Acknowledge(3, matchIndex: 2);
        Assert.Equal(0, node.Node.CommitIndex);

        // Once an entry of its own term is on a majority, everything before it commits too.
        node.Acknowledge(2, matchIndex: 3);
        node.Acknowledge(3, matchIndex: 3);
        Assert.Equal(3, node.Node.CommitIndex);
        Assert.Equal([1L, 2L, 3L], node.Applied.Select(e => e.Index));
    }

    [Fact]
    public void An_old_acknowledgement_does_not_lower_what_a_follower_is_known_to_hold()
    {
        var node = new ScriptedNode();
        node.WinElection();
        node.Node.Propose([[1], [2]]);
        node.Acknowledge(2, matchIndex: 3);
        node.Acknowledge(2, matchIndex: 1);
        Assert.Equal(3, node.Node.MatchIndexes[2]);
    }

    [Fact]
    public void Backs_up_one_term_per_rejection_not_one_entry()
    {
        // The follower has a long useless tail from term 2; the leader's log went on in term 3.
        var leader = new ScriptedNode(id: 1, term: 3, logTerms: [1, 1, 3, 3, 3, 3, 3, 3]);
        var follower = new ScriptedNode(id: 2, term: 3, logTerms: [1, 1, 2, 2, 2, 2, 2, 2, 2]);
        leader.Advance(1000);
        leader.Node.Receive(new RequestVoteReply(3, leader.Node.Term, Granted: true));

        var rejections = 0;
        for (var i = 0; i < 10 && leader.Node.MatchIndexes[2] < 9; i++)
        {
            follower.Node.Receive(leader.Sent.Last(s => s.To == 2).Message);
            var reply = follower.LastSent<AppendEntriesReply>();
            rejections += reply.Success ? 0 : 1;
            leader.Node.Receive(reply);
        }

        Assert.Equal(1, rejections);
        Assert.Equal([1L, 1L, 3L, 3L, 3L, 3L, 3L, 3L, 4L], follower.DiskTerms);
    }

    [Fact]
    public void A_lost_batch_is_sent_again_with_the_next_heartbeat()
    {
        var node = new ScriptedNode();
        node.WinElection();
        node.Acknowledge(2, matchIndex: 1);
        node.Node.Propose([[1]]);
        node.Sent.Clear();
        node.Advance(60);
        var resent = (AppendEntries)node.Sent.Single(s => s.To == 2).Message;
        Assert.Equal(2, resent.Entries.Single().Index);
    }

    [Fact]
    public void A_cluster_of_one_commits_by_itself()
    {
        var node = new ScriptedNode(clusterSize: 1);
        node.WinElection();
        node.Node.Propose([[1]]);
        node.Node.RequestRead([7]);
        node.Node.Settle();
        Assert.Equal(2, node.Node.CommitIndex);
        Assert.Equal([7L], node.ReadsReady);
    }

    // ---------------------------------------------------------------- linearizable reads

    [Fact]
    public void A_read_waits_for_a_heartbeat_round_that_started_after_it()
    {
        var node = new ScriptedNode();
        node.WinElection();
        node.Acknowledge(2, matchIndex: 1);
        node.Node.RequestRead([7]);
        var round = node.LastSent<AppendEntries>().Round;

        node.Acknowledge(3, matchIndex: 1, round: round - 1);
        Assert.Empty(node.ReadsReady);

        node.Acknowledge(3, matchIndex: 1, round: round);
        Assert.Equal([7L], node.ReadsReady);
    }

    /// <summary>
    /// A bug the simulator found in the first version. The node led term 1, lost it, and leads term 2. A follower already in term 2
    /// refuses a late message from term 1, so its answer carries term 2 and an old, higher round number.
    /// </summary>
    [Fact]
    public void A_refusal_of_a_message_from_an_earlier_term_does_not_confirm_a_read()
    {
        var node = new ScriptedNode();
        node.WinElection();
        node.Advance(400);
        node.WinElection();
        Assert.Equal((RaftRole.Leader, 2L), (node.Node.Role, node.Node.Term));
        node.Acknowledge(2, matchIndex: 2);

        node.Node.Receive(new AppendEntriesReply(3, Term: 2, LeaderTerm: 1, false, 0, 0, 0, 0, Round: 16));
        node.Node.RequestRead([7]);
        node.Node.Settle();
        Assert.Empty(node.ReadsReady);
    }

    [Fact]
    public void A_new_leader_does_not_answer_reads_before_its_no_op_commits()
    {
        var node = new ScriptedNode(term: 1, logTerms: [1]);
        node.WinElection();
        node.Node.RequestRead([7]);
        var round = node.LastSent<AppendEntries>().Round;

        node.Acknowledge(2, matchIndex: 1, round);
        Assert.Empty(node.ReadsReady);

        node.Acknowledge(2, matchIndex: 2, round);
        Assert.Equal([7L], node.ReadsReady);
    }

    [Fact]
    public void Followers_do_not_accept_writes_or_reads()
    {
        var node = new ScriptedNode();
        Assert.Null(node.Node.Propose([[1]]));
        Assert.False(node.Node.RequestRead([1]));
    }
}
