package dev.centen.dislock.raft.message;

/**
 * RequestVote (Raft §5.2), sent as {@code POST /raft/votes}. With {@code preVote} set it only asks whether the peer
 * <em>would</em> vote for the candidate in {@code term}; the receiver changes no state (Raft thesis §9.6).
 */
public record VoteRequest(long term, String candidateId, long lastLogIndex, long lastLogTerm, boolean preVote) {
}
