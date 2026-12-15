package dev.centen.dislock.raft.rest;

import dev.centen.dislock.raft.RaftNode;
import dev.centen.dislock.raft.RaftStatus;
import dev.centen.dislock.raft.message.AppendEntriesRequest;
import dev.centen.dislock.raft.message.AppendEntriesResponse;
import dev.centen.dislock.raft.message.InstallSnapshotRequest;
import dev.centen.dislock.raft.message.InstallSnapshotResponse;
import dev.centen.dislock.raft.message.VoteRequest;
import dev.centen.dislock.raft.message.VoteResponse;
import io.smallrye.common.annotation.RunOnVirtualThread;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;

/**
 * Raft's RPCs exposed as REST resources. Peers talk to each other with plain HTTP/JSON:
 * <ul>
 *   <li>{@code POST /raft/votes}: RequestVote / pre-vote, answered with the ballot;</li>
 *   <li>{@code POST /raft/entries}: AppendEntries (append to the log; empty body list = heartbeat);</li>
 *   <li>{@code PUT /raft/snapshot}: InstallSnapshot (replace the follower's state with the leader's snapshot);</li>
 *   <li>{@code GET /raft/status}: read-only view of the node for operators.</li>
 * </ul>
 * A refused vote or a failed consistency check is a normal answer (200 with the Raft response), not an HTTP error.
 */
@Path("/raft")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
public class RaftResource {

    @Inject
    RaftNode node;

    @POST
    @Path("votes")
    @ClusterInternal
    @RunOnVirtualThread
    public VoteResponse vote(VoteRequest request) {
        return node.handleVoteRequest(request);
    }

    @POST
    @Path("entries")
    @ClusterInternal
    @RunOnVirtualThread
    public AppendEntriesResponse appendEntries(AppendEntriesRequest request) {
        return node.handleAppendEntries(request);
    }

    @PUT
    @Path("snapshot")
    @ClusterInternal
    @RunOnVirtualThread
    public InstallSnapshotResponse installSnapshot(InstallSnapshotRequest request) {
        return node.handleInstallSnapshot(request);
    }

    @GET
    @Path("status")
    @RunOnVirtualThread
    public RaftStatus status() {
        return node.status();
    }
}
