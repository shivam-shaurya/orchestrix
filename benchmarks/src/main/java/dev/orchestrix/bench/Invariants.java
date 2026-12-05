package dev.orchestrix.bench;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Scheduler invariants checked on the persisted state after every trial (the same checks as
 * {@code RandomizedScheduleIT}). Returns the violated invariants with their counts; empty means all
 * hold. A trial with violations is reported as failed, not discarded.
 */
final class Invariants {

    private Invariants() {}

    private static final Map<String, String> CHECKS = new LinkedHashMap<>();

    static {
        CHECKS.put("attempt rows = attempt_count", """
                SELECT count(*) FROM task_runs t
                WHERE t.attempt_count <> (SELECT count(*) FROM task_attempts a WHERE a.task_run_id = t.id)""");
        CHECKS.put("fencing token = attempt number", "SELECT count(*) FROM task_attempts WHERE fencing_token <> attempt_no");
        CHECKS.put("SUCCEEDED task has exactly one SUCCEEDED attempt; others none", """
                SELECT count(*) FROM task_runs t
                WHERE (SELECT count(*) FROM task_attempts a WHERE a.task_run_id = t.id AND a.outcome = 'SUCCEEDED')
                      <> CASE WHEN t.state = 'SUCCEEDED' THEN 1 ELSE 0 END""");
        CHECKS.put("RUNNING attempt only as the current attempt of a RUNNING task", """
                SELECT count(*) FROM task_attempts a JOIN task_runs t ON t.id = a.task_run_id
                WHERE a.outcome = 'RUNNING' AND NOT (t.state = 'RUNNING' AND t.attempt_count = a.attempt_no)""");
        CHECKS.put("child started only after its parent succeeded (event order)", """
                SELECT count(*) FROM task_dependencies d
                JOIN task_runs p ON p.id = d.parent_task_id
                JOIN task_runs c ON c.id = d.child_task_id
                JOIN workflow_events cs ON cs.run_id = c.run_id AND cs.task_key = c.task_key AND cs.type = 'TASK_STARTED'
                LEFT JOIN workflow_events ps ON ps.run_id = p.run_id AND ps.task_key = p.task_key AND ps.type = 'TASK_SUCCEEDED'
                WHERE ps.seq IS NULL OR cs.seq < ps.seq""");
        CHECKS.put("at most one TASK_SUCCEEDED event per task", """
                SELECT count(*) FROM (SELECT run_id, task_key FROM workflow_events WHERE type = 'TASK_SUCCEEDED'
                                      GROUP BY run_id, task_key HAVING count(*) > 1) x""");
        CHECKS.put("event seq contiguous from 1", """
                SELECT count(*) FROM workflow_runs r
                WHERE r.event_seq <> (SELECT count(*) FROM workflow_events e WHERE e.run_id = r.id)
                   OR r.event_seq <> (SELECT COALESCE(max(seq), 0) FROM workflow_events e WHERE e.run_id = r.id)""");
        CHECKS.put("terminal run has only terminal tasks", """
                SELECT count(*) FROM task_runs t JOIN workflow_runs r ON r.id = t.run_id
                WHERE r.status IN ('SUCCEEDED', 'FAILED') AND t.state NOT IN ('SUCCEEDED', 'FAILED', 'SKIPPED')""");
        CHECKS.put("SUCCEEDED run has only SUCCEEDED tasks", """
                SELECT count(*) FROM task_runs t JOIN workflow_runs r ON r.id = t.run_id
                WHERE r.status = 'SUCCEEDED' AND t.state <> 'SUCCEEDED'""");
        CHECKS.put("one ledger row per effect key (no duplicate effect)", """
                SELECT count(*) FROM (SELECT effect_key FROM demo_effects GROUP BY effect_key HAVING count(*) > 1) x""");
    }

    static Map<String, Long> check(Connection db) throws SQLException {
        Map<String, Long> violations = new LinkedHashMap<>();
        try (Statement s = db.createStatement()) {
            for (Map.Entry<String, String> c : CHECKS.entrySet()) {
                try (ResultSet rs = s.executeQuery(c.getValue())) {
                    rs.next();
                    long n = rs.getLong(1);
                    if (n != 0) {
                        violations.put(c.getKey(), n);
                    }
                }
            }
        }
        return violations;
    }

    static int count() {
        return CHECKS.size();
    }
}
