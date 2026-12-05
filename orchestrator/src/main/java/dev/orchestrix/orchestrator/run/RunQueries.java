package dev.orchestrix.orchestrator.run;

import dev.orchestrix.orchestrator.config.JsonCodec;
import dev.orchestrix.orchestrator.run.RunViews.AttemptView;
import dev.orchestrix.orchestrator.run.RunViews.EffectView;
import dev.orchestrix.orchestrator.run.RunViews.EventView;
import dev.orchestrix.orchestrator.run.RunViews.FailedTaskView;
import dev.orchestrix.orchestrator.run.RunViews.RunDetail;
import dev.orchestrix.orchestrator.run.RunViews.RunSummary;
import dev.orchestrix.orchestrator.run.RunViews.Stats;
import dev.orchestrix.orchestrator.run.RunViews.TaskView;
import java.time.Duration;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Read-only queries. A run's detail is read in one REPEATABLE READ read-only transaction so the
 * run row and its task rows come from the same snapshot. No locks are taken.
 */
@Repository
public class RunQueries {

    private static final String SUMMARY = """
            SELECT r.id, d.name, d.version, r.status, r.idempotency_key, r.created_at, r.updated_at, r.finished_at,
                   r.input::text AS input
            FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id""";

    private final JdbcTemplate jdbc;
    private final JsonCodec json;
    private final TransactionTemplate snapshotTx;

    public RunQueries(JdbcTemplate jdbc, JsonCodec json, PlatformTransactionManager transactionManager) {
        this.jdbc = jdbc;
        this.json = json;
        this.snapshotTx = new TransactionTemplate(transactionManager);
        this.snapshotTx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.snapshotTx.setReadOnly(true);
    }

    public List<RunSummary> list(int limit) {
        return jdbc.query(SUMMARY + " ORDER BY r.created_at DESC, r.id LIMIT ?", this::summary, limit);
    }

    public Optional<RunDetail> detail(UUID runId) {
        return snapshotTx.execute(status -> {
            List<Map.Entry<RunSummary, String>> rows = jdbc.query(SUMMARY + " WHERE r.id = ?",
                    (rs, i) -> Map.entry(summary(rs, i), rs.getString("input")), runId);
            if (rows.isEmpty()) {
                return Optional.<RunDetail>empty();
            }
            Map<Long, List<String>> parents = new HashMap<>();
            jdbc.query("""
                    SELECT dep.child_task_id, p.task_key FROM task_dependencies dep
                    JOIN task_runs p ON p.id = dep.parent_task_id
                    WHERE dep.run_id = ? ORDER BY p.topo_index""",
                    rs -> {
                        parents.computeIfAbsent(rs.getLong(1), k -> new ArrayList<>()).add(rs.getString(2));
                    },
                    runId);
            Map<Long, List<AttemptView>> attempts = new HashMap<>();
            jdbc.query("""
                    SELECT a.task_run_id, a.attempt_no, a.worker_id, w.name, a.fencing_token, a.outcome, a.error,
                           a.claimed_at, a.finished_at
                    FROM task_attempts a JOIN task_runs t ON t.id = a.task_run_id JOIN workers w ON w.id = a.worker_id
                    WHERE t.run_id = ? ORDER BY a.task_run_id, a.attempt_no""",
                    rs -> {
                        attempts.computeIfAbsent(rs.getLong("task_run_id"), k -> new ArrayList<>()).add(new AttemptView(
                                rs.getInt("attempt_no"), rs.getObject("worker_id", UUID.class), rs.getString("name"),
                                rs.getLong("fencing_token"), rs.getString("outcome"), rs.getString("error"),
                                instant(rs, "claimed_at"), instant(rs, "finished_at")));
                    },
                    runId);
            List<TaskView> tasks = jdbc.query("""
                    SELECT t.id, t.task_key, t.task_type, t.state, t.attempt_count, t.output::text AS output, t.error,
                           t.started_at, t.finished_at, t.updated_at, t.owner_worker_id, w.name AS owner_name,
                           t.fencing_version, t.lease_expires_at, t.attempt_deadline,
                           CASE WHEN t.state = 'RETRY_WAIT' THEN t.available_at END AS retry_at
                    FROM task_runs t LEFT JOIN workers w ON w.id = t.owner_worker_id
                    WHERE t.run_id = ? ORDER BY t.topo_index""",
                    (rs, i) -> new TaskView(
                            rs.getString("task_key"),
                            rs.getString("task_type"),
                            rs.getString("state"),
                            rs.getInt("attempt_count"),
                            List.copyOf(parents.getOrDefault(rs.getLong("id"), List.of())),
                            json.readMap(rs.getString("output")),
                            rs.getString("error"),
                            instant(rs, "started_at"),
                            instant(rs, "finished_at"),
                            instant(rs, "updated_at"),
                            rs.getObject("owner_worker_id", UUID.class),
                            rs.getString("owner_name"),
                            rs.getLong("fencing_version"),
                            instant(rs, "lease_expires_at"),
                            instant(rs, "attempt_deadline"),
                            instant(rs, "retry_at"),
                            List.copyOf(attempts.getOrDefault(rs.getLong("id"), List.of()))),
                    runId);
            List<EffectView> effects = jdbc.query("""
                    SELECT effect_key, effect_type, request_count, result::text AS result, created_at, last_requested_at
                    FROM demo_effects WHERE effect_key LIKE ? ORDER BY created_at""",
                    (rs, i) -> new EffectView(rs.getString("effect_key"), rs.getString("effect_type"), rs.getInt("request_count"),
                            json.readMap(rs.getString("result")), instant(rs, "created_at"), instant(rs, "last_requested_at")),
                    runId + ":%");
            Instant now = jdbc.queryForObject("SELECT now()", (rs, i) -> instant(rs, "now"));
            return Optional.of(new RunDetail(rows.get(0).getKey(), json.readMap(rows.get(0).getValue()), tasks, effects, now));
        });
    }

    /** Run status, or empty if the run does not exist. */
    public Optional<String> status(UUID runId) {
        return jdbc.queryForList("SELECT status FROM workflow_runs WHERE id = ?", String.class, runId).stream().findFirst();
    }

    /** Terminally failed tasks across all runs, newest first. */
    public List<FailedTaskView> failedTasks(int limit) {
        return jdbc.query("""
                SELECT t.run_id, d.name, d.version, r.status, t.task_key, t.task_type, t.attempt_count, t.error, t.finished_at
                FROM task_runs t JOIN workflow_runs r ON r.id = t.run_id JOIN workflow_definitions d ON d.id = r.definition_id
                WHERE t.state = 'FAILED' ORDER BY t.finished_at DESC NULLS LAST LIMIT ?""",
                (rs, i) -> new FailedTaskView(rs.getObject("run_id", UUID.class), rs.getString("name"), rs.getInt("version"),
                        rs.getString("status"), rs.getString("task_key"), rs.getString("task_type"), rs.getInt("attempt_count"),
                        rs.getString("error"), instant(rs, "finished_at")),
                limit);
    }

    /** Whole-database aggregates; each count is a separate statement in one snapshot. */
    public Stats stats(Duration staleAfter) {
        return snapshotTx.execute(status -> {
            Map<String, Long> effects = jdbc.queryForMap(
                    "SELECT count(*) AS n, COALESCE(sum(request_count), 0) AS requests FROM demo_effects")
                    .entrySet().stream().collect(LinkedHashMap::new, (m, e) -> m.put(e.getKey(), ((Number) e.getValue()).longValue()), Map::putAll);
            Map<String, Object> workers = jdbc.queryForMap("""
                    SELECT count(*) FILTER (WHERE heartbeat_at >= now() - make_interval(secs => ?)) AS healthy,
                           count(*) FILTER (WHERE heartbeat_at < now() - make_interval(secs => ?)) AS stale
                    FROM workers WHERE heartbeat_at >= now() - interval '1 hour'""",
                    staleAfter.toMillis() / 1000.0, staleAfter.toMillis() / 1000.0);
            return new Stats(
                    counts("SELECT status, count(*) FROM workflow_runs GROUP BY status ORDER BY status"),
                    counts("SELECT state, count(*) FROM task_runs GROUP BY state ORDER BY state"),
                    counts("SELECT outcome, count(*) FROM task_attempts GROUP BY outcome ORDER BY outcome"),
                    jdbc.queryForObject("SELECT count(*) FROM workflow_events WHERE type = 'REPORT_REJECTED'", Long.class),
                    effects.get("n"),
                    effects.get("requests"),
                    effects.get("requests") - effects.get("n"),
                    ((Number) workers.get("healthy")).longValue(),
                    ((Number) workers.get("stale")).longValue(),
                    jdbc.queryForObject("SELECT now()", (rs, i) -> instant(rs, "now")));
        });
    }

    private Map<String, Long> counts(String sql) {
        Map<String, Long> result = new LinkedHashMap<>();
        jdbc.query(sql, rs -> {
            result.put(rs.getString(1), rs.getLong(2));
        });
        return result;
    }

    public boolean exists(UUID runId) {
        return !jdbc.queryForList("SELECT 1 FROM workflow_runs WHERE id = ?", Integer.class, runId).isEmpty();
    }

    /** Events with {@code seq > afterSeq}, in sequence order. */
    public List<EventView> events(UUID runId, long afterSeq, int limit) {
        return jdbc.query("""
                SELECT seq, type, task_key, detail, created_at FROM workflow_events
                WHERE run_id = ? AND seq > ? ORDER BY seq LIMIT ?""",
                (rs, i) -> new EventView(rs.getLong("seq"), rs.getString("type"), rs.getString("task_key"),
                        rs.getString("detail"), instant(rs, "created_at")),
                runId, afterSeq, limit);
    }

    private RunSummary summary(ResultSet rs, int row) throws SQLException {
        return new RunSummary(
                rs.getObject("id", UUID.class),
                rs.getString("name"),
                rs.getInt("version"),
                rs.getString("status"),
                rs.getString("idempotency_key"),
                instant(rs, "created_at"),
                instant(rs, "updated_at"),
                instant(rs, "finished_at"));
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }
}
