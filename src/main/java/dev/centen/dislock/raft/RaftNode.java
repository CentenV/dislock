package dev.centen.dislock.raft;

import dev.centen.dislock.raft.message.AppendEntriesRequest;
import dev.centen.dislock.raft.message.AppendEntriesResponse;
import dev.centen.dislock.raft.message.InstallSnapshotRequest;
import dev.centen.dislock.raft.message.InstallSnapshotResponse;
import dev.centen.dislock.raft.message.VoteRequest;
import dev.centen.dislock.raft.message.VoteResponse;
import dev.centen.dislock.raft.storage.RaftStorage;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import org.jboss.logging.Logger;
import tools.jackson.databind.JsonNode;

/**
 * A Raft consensus node (Ongaro &amp; Ousterhout, "In Search of an Understandable Consensus Algorithm").
 *
 * <p>Implemented: leader election with randomised timeouts, pre-vote and leader stickiness; log replication with
 * fast conflict backtracking; the commit rule of §5.4.2 with a no-op entry per term; linearizable reads via
 * ReadIndex (thesis §6.4); check-quorum (thesis §6.2); log compaction with InstallSnapshot (§7). Cluster membership is
 * static.
 *
 * <p>Concurrency: one {@link ReentrantLock} guards all Raft state, and stable storage is written while holding it, so
 * every state change is durable before it is acted upon or acknowledged. Network calls are never made while holding
 * the lock. Background work runs on virtual threads: a ticker (election and check-quorum timers), one replicator per
 * follower while leading, and a single applier that feeds committed entries to the {@link StateMachine}.
 */
public final class RaftNode implements AutoCloseable {

    private static final Logger LOG = Logger.getLogger(RaftNode.class);
    private static final int MAX_APPLY_BATCH = 512;

    private final String id;
    private final Map<String, Peer> members;
    private final List<Peer> peers;
    private final RaftOptions options;
    private final RaftStorage storage;
    private final RaftTransport transport;
    private final StateMachine stateMachine;
    private final RaftTelemetry telemetry;

    private final ReentrantLock lock = new ReentrantLock();
    /** Signalled on every state change that a waiting thread may care about. */
    private final Condition changed = lock.newCondition();

    // Persistent state (Figure 2); written to storage before it is used. Volatile only for lock-free metrics.
    private volatile long currentTerm;
    private String votedFor;

    // Volatile state on all servers.
    private volatile Role role = Role.FOLLOWER;
    private volatile String leaderId;
    private volatile long commitIndex;
    private volatile long lastApplied;
    private long electionDeadline;
    private long lastLeaderContact;
    private long electionAttempt;
    private final Set<String> votesGranted = new HashSet<>();
    private Span electionSpan;
    /** A snapshot received from the leader, waiting for the applier to load it into the state machine. */
    private Snapshot pendingRestore;
    /** Commands proposed by this node while leading, keyed by log index, awaiting their result. */
    private final Map<Long, Pending> pending = new HashMap<>();

    // Volatile state on leaders, reinitialised after each election.
    private final Map<String, Progress> progress = new LinkedHashMap<>();
    private long termStartIndex;
    private long readRound;

    private volatile boolean running;
    private boolean closed;
    private final List<Thread> threads = new CopyOnWriteArrayList<>();
    private final List<AutoCloseable> gauges;

    public RaftNode(String id, Collection<Peer> members, RaftOptions options, RaftStorage storage,
                    RaftTransport transport, StateMachine stateMachine, RaftTelemetry telemetry) {
        this.id = Objects.requireNonNull(id, "id");
        Map<String, Peer> all = new LinkedHashMap<>();
        for (Peer p : members) {
            if (all.put(p.id(), p) != null) {
                throw new IllegalArgumentException("duplicate member id " + p.id());
            }
        }
        if (!all.containsKey(id)) {
            throw new IllegalArgumentException("node " + id + " is not a member of " + all.keySet());
        }
        this.members = Collections.unmodifiableMap(all);
        this.peers = all.values().stream().filter(p -> !p.id().equals(id)).toList();
        this.options = Objects.requireNonNull(options, "options");
        this.storage = Objects.requireNonNull(storage, "storage");
        this.transport = Objects.requireNonNull(transport, "transport");
        this.stateMachine = Objects.requireNonNull(stateMachine, "stateMachine");
        this.telemetry = Objects.requireNonNull(telemetry, "telemetry");

        HardState hardState = storage.hardState();
        this.currentTerm = hardState.term();
        this.votedFor = hardState.votedFor();
        Snapshot snapshot = storage.snapshot();
        if (snapshot != null) {
            stateMachine.restore(snapshot.data());
            this.commitIndex = snapshot.lastIncludedIndex();
            this.lastApplied = snapshot.lastIncludedIndex();
        }
        this.gauges = telemetry.registerGauges(id, () -> currentTerm, () -> commitIndex, () -> lastApplied,
                () -> role == Role.LEADER);
    }

    // =========================================================================================== lifecycle

    /** Starts the timers and the applier. The node answers RPCs as soon as it is constructed. */
    public void start() {
        lock.lock();
        try {
            if (running || closed) {
                throw new IllegalStateException("node " + id + " already started or closed");
            }
            running = true;
            // A single-node cluster has nobody to wait for.
            electionDeadline = peers.isEmpty() ? System.nanoTime() : randomElectionDeadline();
        } finally {
            lock.unlock();
        }
        startThread("raft-ticker-" + id, this::tickLoop);
        startThread("raft-applier-" + id, this::applyLoop);
        LOG.infof("Raft node %s started (term %d, members %s)", id, currentTerm, members.keySet());
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            running = false;
            failAllPending(() -> new RaftException("node " + id + " shut down"));
            telemetry.endElection(electionSpan, "aborted");
            electionSpan = null;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        for (Thread t : threads) {
            t.interrupt();
        }
        for (Thread t : threads) {
            try {
                t.join(Duration.ofSeconds(2));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        for (AutoCloseable gauge : gauges) {
            try {
                gauge.close();
            } catch (Exception e) {
                LOG.debug("error closing gauge", e);
            }
        }
        storage.close();
        LOG.infof("Raft node %s stopped", id);
    }

    // =========================================================================================== queries

    public String id() {
        return id;
    }

    public Map<String, Peer> members() {
        return members;
    }

    public boolean isLeader() {
        return role == Role.LEADER;
    }

    public Role role() {
        return role;
    }

    public long currentTerm() {
        return currentTerm;
    }

    public long commitIndex() {
        return commitIndex;
    }

    public long lastApplied() {
        return lastApplied;
    }

    /** The leader this node currently knows of. */
    public Optional<Peer> leader() {
        String leader = leaderId;
        return leader == null ? Optional.empty() : Optional.ofNullable(members.get(leader));
    }

    /** Waits until some leader is known (useful while an election is in progress). */
    public Optional<Peer> awaitLeader(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        lock.lock();
        try {
            while (leaderId == null && running) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                changed.awaitNanos(remaining);
            }
            return leader();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return leader();
        } finally {
            lock.unlock();
        }
    }

    public RaftStatus status() {
        lock.lock();
        try {
            long now = System.nanoTime();
            List<RaftStatus.PeerStatus> peerStatus = new ArrayList<>();
            for (Peer peer : peers) {
                Progress p = role == Role.LEADER ? progress.get(peer.id()) : null;
                peerStatus.add(p == null
                        ? new RaftStatus.PeerStatus(peer.id(), peer.url(), null, null, null)
                        : new RaftStatus.PeerStatus(peer.id(), peer.url(), p.nextIndex, p.matchIndex,
                        (now - p.lastResponse) / 1_000_000));
            }
            return new RaftStatus(id, role, currentTerm, leaderId, leader().map(Peer::url).orElse(null), votedFor,
                    commitIndex, lastApplied, storage.lastIndex(), storage.lastTerm(), storage.snapshotIndex(),
                    peerStatus);
        } finally {
            lock.unlock();
        }
    }

    // =========================================================================================== client API

    /**
     * Proposes a command. Only the leader accepts commands.
     *
     * @return completes with the state machine's result once the command is committed and applied on this node;
     *         fails with {@link CommandDroppedException} if a new leader overwrote it, or {@link RaftException} if the
     *         node shuts down first
     * @throws NotLeaderException if this node is not the leader
     */
    public CompletableFuture<Object> submit(JsonNode command) {
        Objects.requireNonNull(command, "command");
        lock.lock();
        try {
            requireLeader();
            long index = storage.lastIndex() + 1;
            Span span = telemetry.startPropose(id, index, currentTerm);
            LogEntry entry = new LogEntry(currentTerm, index, EntryType.COMMAND, command, telemetry.inject(span));
            // shortcut: one fsync per command under the node lock, so writes serialize (a few hundred/s on SSD) and
            // heartbeats wait behind them; batch concurrent proposals into one append (group commit) if load needs more.
            try {
                storage.append(List.of(entry));
            } catch (RuntimeException e) {
                RaftTelemetry.fail(span, e);
                span.end();
                throw e;
            }
            CompletableFuture<Object> result = new CompletableFuture<>();
            pending.put(index, new Pending(entry.term(), result, span, System.nanoTime()));
            advanceCommitIndex();
            changed.signalAll();
            return result;
        } finally {
            lock.unlock();
        }
    }

    /**
     * ReadIndex (thesis §6.4): returns once this node has confirmed it is still the leader and has applied every entry
     * committed before the call. Reading the state machine afterwards is linearizable without writing to the log.
     *
     * @throws NotLeaderException  if this node is not (or stops being) the leader
     * @throws RaftTimeoutException if leadership could not be confirmed in time (e.g. in a minority partition)
     */
    public long readIndex(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Span span = null;
        lock.lock();
        try {
            // Checked before the span starts: on a follower this is routine (the request is forwarded), not an error.
            requireLeader();
            span = telemetry.startReadIndex(id);
            long term = currentTerm;
            // 1. The leader must have committed an entry of its own term to know the latest commit index.
            while (commitIndex < termStartIndex) {
                awaitLeadership(deadline, term);
            }
            long readIndex = commitIndex;
            // 2. Confirm leadership with a round of heartbeats sent after the read arrived.
            if (!peers.isEmpty()) {
                long round = ++readRound;
                changed.signalAll();
                while (acknowledged(round) < quorum()) {
                    awaitLeadership(deadline, term);
                }
            }
            // 3. Wait for the state machine to catch up with the read index.
            while (lastApplied < readIndex) {
                awaitUntil(deadline);
            }
            span.setAttribute(RaftTelemetry.LOG_INDEX, readIndex);
            return readIndex;
        } catch (RuntimeException e) {
            RaftTelemetry.fail(span, e);
            throw e;
        } finally {
            lock.unlock();
            if (span != null) {
                span.end();
            }
        }
    }

    // =========================================================================================== RPC handlers

    /** Handles RequestVote and pre-vote requests (Raft §5.2, §5.4.1; thesis §4.2.3, §9.6). */
    public VoteResponse handleVoteRequest(VoteRequest req) {
        lock.lock();
        try {
            requireOpen();
            if (!members.containsKey(req.candidateId())) {
                LOG.warnf("ignoring vote request from unknown node %s", req.candidateId());
                return new VoteResponse(currentTerm, false);
            }
            // Leader stickiness: while we hear from a leader, don't let a disconnected server depose it.
            long now = System.nanoTime();
            boolean leaderActive = (role == Role.LEADER && options.checkQuorum())
                    || (role == Role.FOLLOWER && leaderId != null && !leaderId.equals(req.candidateId())
                    && now - lastLeaderContact < options.electionTimeoutMin().toNanos());
            if (req.term() > currentTerm && leaderActive) {
                return new VoteResponse(currentTerm, false);
            }
            if (req.term() < currentTerm) {
                return new VoteResponse(currentTerm, false);
            }
            boolean upToDate = req.lastLogTerm() > storage.lastTerm()
                    || (req.lastLogTerm() == storage.lastTerm() && req.lastLogIndex() >= storage.lastIndex());
            if (req.preVote()) {
                // Never change state for a pre-vote.
                boolean canVote = req.term() > currentTerm
                        || (votedFor == null && leaderId == null)
                        || req.candidateId().equals(votedFor);
                boolean grant = canVote && upToDate;
                return new VoteResponse(grant ? req.term() : currentTerm, grant);
            }
            if (req.term() > currentTerm) {
                becomeFollower(req.term(), null);
            }
            if ((votedFor == null || votedFor.equals(req.candidateId())) && upToDate) {
                votedFor = req.candidateId();
                storage.saveHardState(new HardState(currentTerm, votedFor));
                electionDeadline = randomElectionDeadline();
                LOG.debugf("%s voted for %s in term %d", id, votedFor, currentTerm);
                return new VoteResponse(currentTerm, true);
            }
            return new VoteResponse(currentTerm, false);
        } finally {
            lock.unlock();
        }
    }

    /** Handles AppendEntries (Raft §5.3). */
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest req) {
        lock.lock();
        try {
            requireOpen();
            if (req.term() < currentTerm || !members.containsKey(req.leaderId())) {
                return AppendEntriesResponse.rejected(currentTerm);
            }
            if (req.term() > currentTerm || role != Role.FOLLOWER) {
                becomeFollower(req.term(), req.leaderId());
            }
            recordLeaderContact(req.leaderId());

            long snapshotIndex = storage.snapshotIndex();
            long prevIndex = req.prevLogIndex();
            List<LogEntry> entries = req.entries();
            long lastNewIndex = req.prevLogIndex() + entries.size();
            if (prevIndex < snapshotIndex) {
                // Entries covered by our snapshot are committed, hence identical to the leader's: skip them.
                int skip = (int) Math.min(entries.size(), snapshotIndex - prevIndex);
                entries = entries.subList(skip, entries.size());
                prevIndex += skip;
                if (prevIndex < snapshotIndex) {
                    return AppendEntriesResponse.accepted(currentTerm);
                }
            } else {
                // Consistency check.
                if (prevIndex > storage.lastIndex()) {
                    return AppendEntriesResponse.conflict(currentTerm, storage.lastIndex() + 1, 0);
                }
                long localTerm = storage.termAt(prevIndex);
                if (localTerm != req.prevLogTerm()) {
                    long first = prevIndex;
                    while (first - 1 > snapshotIndex && storage.termAt(first - 1) == localTerm) {
                        first--;
                    }
                    return AppendEntriesResponse.conflict(currentTerm, first, localTerm);
                }
            }

            // Skip entries we already have; truncate at the first conflict; append the rest.
            int i = 0;
            while (i < entries.size()) {
                LogEntry e = entries.get(i);
                if (e.index() > storage.lastIndex()) {
                    break;
                }
                if (storage.termAt(e.index()) != e.term()) {
                    if (e.index() <= commitIndex) {
                        throw new IllegalStateException("leader " + req.leaderId() + " conflicts with committed entry "
                                + e.index() + " on " + id);
                    }
                    LOG.infof("%s truncating its log from index %d (conflict with leader %s)", id, e.index(), req.leaderId());
                    storage.truncateFrom(e.index());
                    dropPendingFrom(e.index());
                    break;
                }
                i++;
            }
            if (i < entries.size()) {
                List<LogEntry> toAppend = List.copyOf(entries.subList(i, entries.size()));
                List<Span> spans = telemetry.startReplicate(id, toAppend);
                try {
                    storage.append(toAppend);
                } catch (RuntimeException e) {
                    spans.forEach(s -> RaftTelemetry.fail(s, e));
                    throw e;
                } finally {
                    RaftTelemetry.endAll(spans);
                }
            }

            if (req.leaderCommit() > commitIndex) {
                long newCommit = Math.min(req.leaderCommit(), lastNewIndex);
                if (newCommit > commitIndex) {
                    setCommitIndex(newCommit);
                }
            }
            return AppendEntriesResponse.accepted(currentTerm);
        } finally {
            lock.unlock();
        }
    }

    /** Handles InstallSnapshot (Raft §7). */
    public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest req) {
        lock.lock();
        try {
            requireOpen();
            if (req.term() < currentTerm || !members.containsKey(req.leaderId())) {
                return new InstallSnapshotResponse(currentTerm);
            }
            if (req.term() > currentTerm || role != Role.FOLLOWER) {
                becomeFollower(req.term(), req.leaderId());
            }
            recordLeaderContact(req.leaderId());
            if (req.lastIncludedIndex() <= commitIndex) {
                // We already hold everything this snapshot covers.
                return new InstallSnapshotResponse(currentTerm);
            }
            Snapshot snapshot = new Snapshot(req.lastIncludedIndex(), req.lastIncludedTerm(), req.data());
            storage.installSnapshot(snapshot);
            LOG.infof("%s installed snapshot from %s up to index %d (term %d)", id, req.leaderId(),
                    snapshot.lastIncludedIndex(), snapshot.lastIncludedTerm());
            // Results of commands we proposed as a former leader can no longer be told apart.
            failAllPending(() -> new RaftTimeoutException("outcome unknown: replaced by a snapshot from the leader"));
            commitIndex = snapshot.lastIncludedIndex();
            pendingRestore = snapshot;
            changed.signalAll();
            return new InstallSnapshotResponse(currentTerm);
        } finally {
            lock.unlock();
        }
    }

    // =========================================================================================== elections

    private void tickLoop() {
        while (running) {
            try {
                Thread.sleep(options.tickInterval());
            } catch (InterruptedException e) {
                return;
            }
            lock.lock();
            try {
                if (!running) {
                    return;
                }
                long now = System.nanoTime();
                if (role == Role.LEADER) {
                    if (options.checkQuorum()) {
                        checkQuorum(now);
                    }
                } else if (now >= electionDeadline) {
                    startElection(options.preVote() && !peers.isEmpty());
                }
            } catch (RuntimeException e) {
                LOG.errorf(e, "%s: error in Raft timer", id);
            } finally {
                lock.unlock();
            }
        }
    }

    /** Check-quorum: a leader that has not heard from a majority for an election timeout steps down. */
    private void checkQuorum(long now) {
        long window = options.electionTimeoutMin().toNanos();
        int active = 1;
        for (Progress p : progress.values()) {
            if (now - p.lastResponse < window) {
                active++;
            }
        }
        if (active < quorum()) {
            LOG.warnf("%s lost contact with a majority of the cluster; stepping down as leader of term %d", id, currentTerm);
            becomeFollower(currentTerm, null);
        }
    }

    private void startElection(boolean preVote) {
        long attempt = ++electionAttempt;
        votesGranted.clear();
        votesGranted.add(id);
        leaderId = null;
        VoteRequest request;
        // A candidate whose election timed out starts over (with a pre-vote, normally): that election is over.
        telemetry.endElection(electionSpan, "timeout");
        electionSpan = null;
        if (preVote) {
            role = Role.PRE_CANDIDATE;
            request = new VoteRequest(currentTerm + 1, id, storage.lastIndex(), storage.lastTerm(), true);
            LOG.debugf("%s election timeout; starting pre-vote for term %d", id, currentTerm + 1);
        } else {
            role = Role.CANDIDATE;
            storage.saveHardState(new HardState(currentTerm + 1, id));
            currentTerm++;
            votedFor = id;
            electionSpan = telemetry.startElection(id, currentTerm);
            request = new VoteRequest(currentTerm, id, storage.lastIndex(), storage.lastTerm(), false);
            LOG.infof("%s starting election for term %d", id, currentTerm);
        }
        electionDeadline = randomElectionDeadline();
        if (votesGranted.size() >= quorum()) {
            onElectionWon(preVote);
            return;
        }
        Context context = electionSpan != null && !preVote ? Context.root().with(electionSpan) : Context.root();
        for (Peer peer : peers) {
            startThread("raft-vote-" + id + "-" + peer.id(), context.wrap(() -> requestVote(peer, request, attempt)));
        }
    }

    private void requestVote(Peer peer, VoteRequest request, long attempt) {
        VoteResponse response;
        try {
            response = transport.requestVote(peer, request);
        } catch (InterruptedException e) {
            return;
        } catch (Exception e) {
            LOG.debugf("%s: vote request to %s failed: %s", id, peer.id(), e.toString());
            return;
        }
        lock.lock();
        try {
            if (!running || attempt != electionAttempt) {
                return;
            }
            if (request.preVote()) {
                if (role != Role.PRE_CANDIDATE) {
                    return;
                }
                if (response.voteGranted()) {
                    votesGranted.add(peer.id());
                    if (votesGranted.size() >= quorum()) {
                        onElectionWon(true);
                    }
                } else if (response.term() > currentTerm) {
                    becomeFollower(response.term(), null);
                }
                return;
            }
            if (response.term() > currentTerm) {
                becomeFollower(response.term(), null);
                return;
            }
            if (role == Role.CANDIDATE && currentTerm == request.term() && response.voteGranted()) {
                votesGranted.add(peer.id());
                if (votesGranted.size() >= quorum()) {
                    onElectionWon(false);
                }
            }
        } catch (RuntimeException e) {
            LOG.errorf(e, "%s: error handling vote response from %s", id, peer.id());
        } finally {
            lock.unlock();
        }
    }

    private void onElectionWon(boolean preVote) {
        if (preVote) {
            startElection(false);
        } else {
            becomeLeader();
        }
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        telemetry.endElection(electionSpan, "won");
        electionSpan = null;
        long now = System.nanoTime();
        progress.clear();
        for (Peer peer : peers) {
            progress.put(peer.id(), new Progress(storage.lastIndex() + 1, now));
        }
        // A no-op of the new term lets earlier entries commit and ReadIndex learn the commit index (§8).
        LogEntry noop = LogEntry.noop(currentTerm, storage.lastIndex() + 1);
        storage.append(List.of(noop));
        termStartIndex = noop.index();
        LOG.infof("%s is now the leader for term %d", id, currentTerm);
        long term = currentTerm;
        for (Peer peer : peers) {
            startThread("raft-replicator-" + id + "-" + peer.id(), () -> replicate(peer, term));
        }
        advanceCommitIndex();
        changed.signalAll();
    }

    /** Steps down to follower; adopts {@code term} if it is newer (clearing the vote). */
    private void becomeFollower(long term, String leader) {
        Role previous = role;
        if (term > currentTerm) {
            storage.saveHardState(new HardState(term, null));
            currentTerm = term;
            votedFor = null;
        }
        role = Role.FOLLOWER;
        if (!Objects.equals(leaderId, leader) && leader != null) {
            LOG.infof("%s is following %s in term %d", id, leader, currentTerm);
        }
        leaderId = leader;
        if (previous == Role.LEADER) {
            progress.clear();
            electionDeadline = randomElectionDeadline();
            LOG.infof("%s stepped down as leader (now term %d)", id, currentTerm);
        }
        if (previous == Role.CANDIDATE) {
            telemetry.endElection(electionSpan, "lost");
            electionSpan = null;
        }
        changed.signalAll();
    }

    private void recordLeaderContact(String leader) {
        if (!leader.equals(leaderId)) {
            LOG.infof("%s is following %s in term %d", id, leader, currentTerm);
            leaderId = leader;
            changed.signalAll();
        }
        lastLeaderContact = System.nanoTime();
        electionDeadline = randomElectionDeadline();
    }

    // =========================================================================================== replication

    /** Replicates the log to one follower for as long as this node leads in {@code term}. */
    private void replicate(Peer peer, long term) {
        long heartbeat = options.heartbeatInterval().toNanos();
        long lastSent = 0;
        long retryAt = 0;
        while (true) {
            Object request;
            long round;
            lock.lock();
            try {
                while (true) {
                    if (!running || role != Role.LEADER || currentTerm != term) {
                        return;
                    }
                    Progress p = progress.get(peer.id());
                    long now = System.nanoTime();
                    if (now < retryAt) {
                        changed.awaitNanos(retryAt - now);
                        continue;
                    }
                    boolean heartbeatDue = lastSent == 0 || now - lastSent >= heartbeat;
                    if (heartbeatDue
                            || p.nextIndex <= storage.lastIndex()       // entries to send
                            || p.sentRound < readRound                  // a read waits for confirmation
                            || p.sentCommit < commitIndex) {            // let the follower apply sooner
                        break;
                    }
                    changed.awaitNanos(heartbeat - (now - lastSent));
                }
                Progress p = progress.get(peer.id());
                round = readRound;
                p.sentRound = round;
                p.sentCommit = commitIndex;
                request = buildRequest(p, term);
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
            lastSent = System.nanoTime();
            try {
                if (request instanceof AppendEntriesRequest append) {
                    onAppendEntriesResponse(peer, term, append, transport.appendEntries(peer, append), round);
                } else {
                    InstallSnapshotRequest install = (InstallSnapshotRequest) request;
                    onInstallSnapshotResponse(peer, term, install, transport.installSnapshot(peer, install), round);
                }
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                retryAt = System.nanoTime() + heartbeat;
                LOG.debugf("%s: replication to %s failed: %s", id, peer.id(), e.toString());
            }
        }
    }

    private Object buildRequest(Progress p, long term) {
        if (p.nextIndex <= storage.snapshotIndex()) {
            Snapshot s = storage.snapshot();
            return new InstallSnapshotRequest(term, id, s.lastIncludedIndex(), s.lastIncludedTerm(), s.data());
        }
        long prevIndex = p.nextIndex - 1;
        long last = Math.min(storage.lastIndex(), prevIndex + options.maxEntriesPerRequest());
        List<LogEntry> entries = prevIndex < last ? storage.entries(prevIndex + 1, last) : List.of();
        return new AppendEntriesRequest(term, id, prevIndex, storage.termAt(prevIndex), entries, commitIndex);
    }

    private void onAppendEntriesResponse(Peer peer, long term, AppendEntriesRequest request,
                                         AppendEntriesResponse response, long round) {
        lock.lock();
        try {
            if (response.term() > currentTerm) {
                LOG.infof("%s saw term %d from %s", id, response.term(), peer.id());
                becomeFollower(response.term(), null);
                return;
            }
            if (role != Role.LEADER || currentTerm != term) {
                return;
            }
            Progress p = progress.get(peer.id());
            p.lastResponse = System.nanoTime();
            p.ackedRound = Math.max(p.ackedRound, round);
            if (response.success()) {
                long match = request.prevLogIndex() + request.entries().size();
                p.matchIndex = Math.max(p.matchIndex, match);
                p.nextIndex = Math.max(p.nextIndex, p.matchIndex + 1);
                advanceCommitIndex();
            } else {
                long next;
                if (response.conflictTerm() > 0) {
                    long last = lastIndexOfTerm(response.conflictTerm(), request.prevLogIndex());
                    next = last > 0 ? last + 1 : response.conflictIndex();
                } else {
                    next = response.conflictIndex();
                }
                p.nextIndex = Math.max(p.matchIndex + 1, Math.min(Math.max(next, 1), storage.lastIndex() + 1));
            }
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void onInstallSnapshotResponse(Peer peer, long term, InstallSnapshotRequest request,
                                           InstallSnapshotResponse response, long round) {
        lock.lock();
        try {
            if (response.term() > currentTerm) {
                becomeFollower(response.term(), null);
                return;
            }
            if (role != Role.LEADER || currentTerm != term) {
                return;
            }
            Progress p = progress.get(peer.id());
            p.lastResponse = System.nanoTime();
            p.ackedRound = Math.max(p.ackedRound, round);
            p.matchIndex = Math.max(p.matchIndex, request.lastIncludedIndex());
            p.nextIndex = Math.max(p.nextIndex, p.matchIndex + 1);
            LOG.infof("%s sent snapshot up to index %d to %s", id, request.lastIncludedIndex(), peer.id());
            advanceCommitIndex();
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Last index in our log holding {@code term}, searching down from {@code from}; 0 if there is none. */
    private long lastIndexOfTerm(long term, long from) {
        for (long i = Math.min(from, storage.lastIndex()); i > storage.snapshotIndex(); i--) {
            long t = storage.termAt(i);
            if (t == term) {
                return i;
            }
            if (t < term) {
                return 0;
            }
        }
        return storage.snapshotIndex() > 0 && storage.snapshotTerm() == term ? storage.snapshotIndex() : 0;
    }

    /** Commits the highest index replicated on a majority, if it belongs to the current term (§5.4.2). */
    private void advanceCommitIndex() {
        if (role != Role.LEADER) {
            return;
        }
        long[] matches = new long[peers.size() + 1];
        matches[0] = storage.lastIndex();
        int i = 1;
        for (Progress p : progress.values()) {
            matches[i++] = p.matchIndex;
        }
        Arrays.sort(matches);
        long candidate = matches[matches.length - quorum()];
        if (candidate > commitIndex && storage.termAt(candidate) == currentTerm) {
            setCommitIndex(candidate);
        }
    }

    private void setCommitIndex(long index) {
        if (!pending.isEmpty()) {
            for (long i = commitIndex + 1; i <= index; i++) {
                Pending p = pending.get(i);
                if (p != null) {
                    p.span.addEvent("raft.committed");
                }
            }
        }
        commitIndex = index;
        changed.signalAll();
    }

    // =========================================================================================== applying

    private void applyLoop() {
        while (running) {
            List<LogEntry> batch = List.of();
            Snapshot restore = null;
            lock.lock();
            try {
                while (running && pendingRestore == null && lastApplied >= commitIndex) {
                    changed.await();
                }
                if (!running) {
                    return;
                }
                if (pendingRestore != null) {
                    restore = pendingRestore;
                    pendingRestore = null;
                } else {
                    batch = storage.entries(lastApplied + 1, Math.min(commitIndex, lastApplied + MAX_APPLY_BATCH));
                }
            } catch (InterruptedException e) {
                return;
            } finally {
                lock.unlock();
            }
            try {
                if (restore != null) {
                    restoreSnapshot(restore);
                } else {
                    for (LogEntry entry : batch) {
                        applyEntry(entry);
                    }
                    maybeSnapshot();
                }
            } catch (RuntimeException e) {
                LOG.errorf(e, "%s: error in Raft applier", id);
            }
        }
    }

    private void applyEntry(LogEntry entry) {
        Object result = null;
        RuntimeException failure = null;
        Span span = telemetry.startApply(id, entry);
        try {
            if (entry.type() == EntryType.COMMAND) {
                result = stateMachine.apply(entry.index(), entry.command());
            }
        } catch (RuntimeException e) {
            // A deterministic state machine fails identically everywhere, so replicas stay consistent.
            LOG.errorf(e, "%s: state machine failed to apply entry %d", id, entry.index());
            RaftTelemetry.fail(span, e);
            failure = e;
        } finally {
            if (span != null) {
                span.end();
            }
        }
        lock.lock();
        try {
            if (entry.index() != lastApplied + 1) {
                return; // a snapshot overtook this batch
            }
            lastApplied = entry.index();
            Pending p = pending.remove(entry.index());
            if (p != null) {
                if (p.term != entry.term()) {
                    p.fail(new CommandDroppedException(entry.index()), telemetry);
                } else if (failure != null) {
                    p.fail(failure, telemetry);
                } else {
                    p.complete(result, telemetry);
                }
            }
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void restoreSnapshot(Snapshot snapshot) {
        if (snapshot.lastIncludedIndex() <= lastApplied) {
            return;
        }
        stateMachine.restore(snapshot.data());
        lock.lock();
        try {
            lastApplied = snapshot.lastIncludedIndex();
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        LOG.infof("%s restored the state machine from a snapshot at index %d", id, snapshot.lastIncludedIndex());
    }

    /** Compacts the log once enough entries have been applied since the last snapshot (§7). */
    private void maybeSnapshot() {
        long applied = lastApplied;
        lock.lock();
        try {
            if (applied - storage.snapshotIndex() < options.snapshotThreshold()) {
                return;
            }
        } finally {
            lock.unlock();
        }
        // Only this thread mutates the state machine, so the captured state is exactly the state at 'applied'.
        JsonNode data = stateMachine.snapshot();
        lock.lock();
        try {
            if (applied <= storage.snapshotIndex()) {
                return; // a newer snapshot arrived from the leader meanwhile
            }
            storage.installSnapshot(new Snapshot(applied, storage.termAt(applied), data));
            LOG.debugf("%s compacted its log up to index %d", id, applied);
        } finally {
            lock.unlock();
        }
    }

    // =========================================================================================== helpers

    private int quorum() {
        return members.size() / 2 + 1;
    }

    private int acknowledged(long round) {
        int count = 1;
        for (Progress p : progress.values()) {
            if (p.ackedRound >= round) {
                count++;
            }
        }
        return count;
    }

    private long randomElectionDeadline() {
        long min = options.electionTimeoutMin().toNanos();
        long max = options.electionTimeoutMax().toNanos();
        long timeout = max > min ? ThreadLocalRandom.current().nextLong(min, max + 1) : min;
        return System.nanoTime() + timeout;
    }

    private void requireOpen() {
        if (closed) {
            throw new RaftException("node " + id + " is shut down");
        }
    }

    private void requireLeader() {
        requireOpen();
        if (role != Role.LEADER) {
            throw new NotLeaderException(leaderId, leader().map(Peer::url).orElse(null));
        }
    }

    private void awaitLeadership(long deadline, long term) {
        if (role != Role.LEADER || currentTerm != term) {
            throw new NotLeaderException(leaderId, leader().map(Peer::url).orElse(null));
        }
        awaitUntil(deadline);
    }

    private void awaitUntil(long deadline) {
        requireOpen();
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw new RaftTimeoutException("timed out waiting for the cluster");
        }
        try {
            changed.awaitNanos(remaining);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RaftException("interrupted", e);
        }
    }

    /** Our entries from {@code index} on were overwritten: their commands will never be applied. */
    private void dropPendingFrom(long index) {
        Iterator<Map.Entry<Long, Pending>> it = pending.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Long, Pending> e = it.next();
            if (e.getKey() >= index) {
                e.getValue().fail(new CommandDroppedException(e.getKey()), telemetry);
                it.remove();
            }
        }
    }

    private void failAllPending(Supplier<RaftException> error) {
        for (Pending p : pending.values()) {
            p.fail(error.get(), telemetry);
        }
        pending.clear();
    }

    private void startThread(String name, Runnable task) {
        Thread thread = Thread.ofVirtual().name(name).unstarted(() -> {
            try {
                task.run();
            } finally {
                threads.remove(Thread.currentThread());
            }
        });
        threads.add(thread);
        thread.start();
    }

    /** Replication progress of one follower, as tracked by the leader. */
    private static final class Progress {
        long nextIndex;
        long matchIndex;
        long lastResponse;
        long sentRound;
        long ackedRound;
        long sentCommit;

        Progress(long nextIndex, long now) {
            this.nextIndex = nextIndex;
            this.lastResponse = now;
        }
    }

    /** A command proposed by this node, waiting to be applied. */
    private record Pending(long term, CompletableFuture<Object> future, Span span, long startNanos) {

        void complete(Object result, RaftTelemetry telemetry) {
            span.end();
            telemetry.recordCommandDuration(startNanos, "applied");
            future.complete(result);
        }

        void fail(Throwable error, RaftTelemetry telemetry) {
            RaftTelemetry.fail(span, error);
            span.end();
            telemetry.recordCommandDuration(startNanos, error.getClass().getSimpleName());
            future.completeExceptionally(error);
        }
    }
}
