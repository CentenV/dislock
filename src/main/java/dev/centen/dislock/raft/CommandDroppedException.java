package dev.centen.dislock.raft;

/**
 * A proposed command was removed from the log before it was committed (its leader lost leadership and a new leader
 * overwrote it). The command has not been applied and never will be: retrying is safe.
 */
public class CommandDroppedException extends RaftException {

    public CommandDroppedException(long index) {
        super("the command at log index " + index + " was superseded by a new leader and not applied");
    }
}
