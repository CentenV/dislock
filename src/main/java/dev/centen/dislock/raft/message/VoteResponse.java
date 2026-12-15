package dev.centen.dislock.raft.message;

/** Answer to a {@link VoteRequest}: the receiver's term (the requested term for granted pre-votes) and its decision. */
public record VoteResponse(long term, boolean voteGranted) {
}
