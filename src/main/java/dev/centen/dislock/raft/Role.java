package dev.centen.dislock.raft;

/** The role a node currently plays. {@link #PRE_CANDIDATE} is the pre-vote phase (Raft thesis §9.6). */
public enum Role {
    FOLLOWER,
    PRE_CANDIDATE,
    CANDIDATE,
    LEADER
}
