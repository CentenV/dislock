package dev.centen.dislock.config;

import dev.centen.dislock.lock.LockStateMachine;
import dev.centen.dislock.raft.RaftNode;
import dev.centen.dislock.raft.RaftOptions;
import dev.centen.dislock.raft.RaftTelemetry;
import dev.centen.dislock.raft.rest.RestRaftTransport;
import dev.centen.dislock.raft.storage.FileRaftStorage;
import dev.centen.dislock.raft.storage.MemoryRaftStorage;
import dev.centen.dislock.raft.storage.RaftStorage;
import io.opentelemetry.api.OpenTelemetry;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.Executors;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import tools.jackson.databind.json.JsonMapper;

/** Builds this process's {@link RaftNode} from configuration and ties it to the application lifecycle. */
@ApplicationScoped
public class RaftBootstrap {

    @ConfigProperty(name = "quarkus.http.port", defaultValue = "8080")
    int httpPort;

    @Produces
    @Singleton
    HttpClient httpClient(DislockConfig config) {
        return HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(config.raft().rpcTimeout())
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();
    }

    void closeHttpClient(@Disposes HttpClient client) {
        client.close();
    }

    @Produces
    @Singleton
    RaftNode raftNode(DislockConfig config, LockStateMachine stateMachine, HttpClient httpClient, JsonMapper mapper,
                      OpenTelemetry openTelemetry) {
        DislockConfig.Raft raft = config.raft();
        RaftOptions options = new RaftOptions(raft.heartbeatInterval(), raft.electionTimeoutMin(),
                raft.electionTimeoutMax(), raft.tickInterval(), raft.maxEntriesPerRequest(), raft.snapshotThreshold(),
                raft.preVote(), raft.checkQuorum());
        RaftStorage storage = raft.storage() == DislockConfig.Raft.StorageType.FILE
                ? new FileRaftStorage(Path.of(raft.dataDir()), raft.fsync())
                : new MemoryRaftStorage();
        RestRaftTransport transport = new RestRaftTransport(httpClient, mapper, raft.secret(), raft.rpcTimeout(),
                raft.snapshotTimeout(), openTelemetry);
        return new RaftNode(config.nodeId(), ClusterMembers.parse(config.cluster(), config.nodeId(), httpPort),
                options, storage, transport, stateMachine, new RaftTelemetry(openTelemetry));
    }

    void closeRaftNode(@Disposes RaftNode node) {
        node.close();
    }

    void start(@Observes StartupEvent event, RaftNode node) {
        node.start();
    }

    /** Upper bound for a client to wait for an election to produce a leader. */
    public static Duration leaderWait(DislockConfig config) {
        return config.raft().electionTimeoutMax().multipliedBy(2);
    }
}
