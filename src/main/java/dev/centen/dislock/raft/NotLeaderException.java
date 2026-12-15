package dev.centen.dislock.raft;

/** The operation needs the leader and this node is not (or no longer) the leader. */
public class NotLeaderException extends RaftException {

    private final String leaderId;
    private final String leaderUrl;

    public NotLeaderException(String leaderId, String leaderUrl) {
        super(leaderId == null ? "no leader is known" : "not the leader; the leader is " + leaderId);
        this.leaderId = leaderId;
        this.leaderUrl = leaderUrl;
    }

    /** The leader this node knows of, or {@code null} while an election is in progress. */
    public String leaderId() {
        return leaderId;
    }

    public String leaderUrl() {
        return leaderUrl;
    }
}
