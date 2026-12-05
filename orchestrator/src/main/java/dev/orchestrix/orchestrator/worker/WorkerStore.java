package dev.orchestrix.orchestrator.worker;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/**
 * Registered worker processes. Health is derived from {@code heartbeat_at} and is advisory only:
 * task ownership is decided by {@code task_runs.owner_worker_id} and the fencing token, never by
 * worker liveness.
 */
@Repository
public class WorkerStore {

    public record Worker(UUID id, String name, Set<String> capabilities, int maxConcurrency, Instant registeredAt, Instant heartbeatAt) {}

    public record WorkerView(UUID id, String name, List<String> capabilities, int maxConcurrency, Instant registeredAt,
            Instant heartbeatAt, String health, int runningTasks, boolean acceptsDemoFaults, String pendingCommand) {}

    /** Result of a heartbeat: whether the worker is known, and a demo command to deliver (or null). */
    public record HeartbeatResult(boolean known, String command) {}

    public enum CommandOutcome { QUEUED, NOT_FOUND, NOT_ELIGIBLE }

    private final JdbcTemplate jdbc;

    public WorkerStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public UUID register(String name, List<String> capabilities, int maxConcurrency) {
        return register(name, capabilities, maxConcurrency, false);
    }

    public UUID register(String name, List<String> capabilities, int maxConcurrency, boolean acceptsDemoFaults) {
        UUID id = UUID.randomUUID();
        jdbc.update("INSERT INTO workers (id, name, capabilities, max_concurrency, accepts_demo_faults) VALUES (?, ?, ?, ?, ?)",
                id, name, capabilities.toArray(String[]::new), maxConcurrency, acceptsDemoFaults);
        return id;
    }

    /**
     * Records a heartbeat and takes (clears) any pending demo command, atomically: a command is
     * delivered at most once. {@code NO KEY UPDATE} does not conflict with the {@code KEY SHARE}
     * locks that claims take on the worker row through the {@code task_attempts} foreign key.
     */
    public HeartbeatResult heartbeat(UUID workerId) {
        List<String> taken = jdbc.query("""
                UPDATE workers w SET heartbeat_at = now(), pending_command = NULL
                FROM (SELECT id, pending_command FROM workers WHERE id = ? FOR NO KEY UPDATE) old
                WHERE w.id = old.id
                RETURNING old.pending_command""",
                (rs, i) -> rs.getString(1), workerId);
        return taken.isEmpty() ? new HeartbeatResult(false, null) : new HeartbeatResult(true, taken.get(0));
    }

    /**
     * Queues a demo command for a worker that opted in, is healthy and has no command pending.
     */
    public CommandOutcome queueCommand(UUID workerId, String command, Duration staleAfter) {
        int updated = jdbc.update("""
                UPDATE workers SET pending_command = ?
                WHERE id = ? AND accepts_demo_faults AND pending_command IS NULL
                  AND heartbeat_at >= now() - make_interval(secs => ?)""",
                command, workerId, staleAfter.toMillis() / 1000.0);
        if (updated == 1) {
            return CommandOutcome.QUEUED;
        }
        return find(workerId).isPresent() ? CommandOutcome.NOT_ELIGIBLE : CommandOutcome.NOT_FOUND;
    }

    public Optional<Worker> find(UUID workerId) {
        return jdbc.query("SELECT id, name, capabilities, max_concurrency, registered_at, heartbeat_at FROM workers WHERE id = ?",
                (rs, i) -> new Worker(
                        rs.getObject("id", UUID.class),
                        rs.getString("name"),
                        Set.copyOf(Arrays.asList((String[]) rs.getArray("capabilities").getArray())),
                        rs.getInt("max_concurrency"),
                        rs.getObject("registered_at", OffsetDateTime.class).toInstant(),
                        rs.getObject("heartbeat_at", OffsetDateTime.class).toInstant()),
                workerId).stream().findFirst();
    }

    /** Workers seen within the last hour, newest heartbeat first; health computed with database time. */
    public List<WorkerView> list(Duration staleAfter) {
        return jdbc.query("""
                SELECT w.id, w.name, w.capabilities, w.max_concurrency, w.registered_at, w.heartbeat_at,
                       w.heartbeat_at >= now() - make_interval(secs => ?) AS healthy,
                       (SELECT count(*) FROM task_runs t WHERE t.owner_worker_id = w.id AND t.state = 'RUNNING') AS running,
                       w.accepts_demo_faults, w.pending_command
                FROM workers w
                WHERE w.heartbeat_at >= now() - interval '1 hour'
                ORDER BY w.heartbeat_at DESC, w.name""",
                (rs, i) -> new WorkerView(
                        rs.getObject("id", UUID.class),
                        rs.getString("name"),
                        List.of((String[]) rs.getArray("capabilities").getArray()),
                        rs.getInt("max_concurrency"),
                        rs.getObject("registered_at", OffsetDateTime.class).toInstant(),
                        rs.getObject("heartbeat_at", OffsetDateTime.class).toInstant(),
                        rs.getBoolean("healthy") ? "HEALTHY" : "STALE",
                        rs.getInt("running"),
                        rs.getBoolean("accepts_demo_faults"),
                        rs.getString("pending_command")),
                staleAfter.toMillis() / 1000.0);
    }
}
