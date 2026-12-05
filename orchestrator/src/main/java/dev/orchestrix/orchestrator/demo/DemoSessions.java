package dev.orchestrix.orchestrator.demo;

import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import dev.orchestrix.orchestrator.error.TooManyRequestsException;
import dev.orchestrix.orchestrator.error.UnauthorizedException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Demo sessions: server-issued ids with a TTL and quotas on what the holder may start. They limit
 * load and abuse of a shared demo; they do not isolate sessions from each other (all sessions share
 * the same workers and database), and they are not user authentication.
 *
 * <p>Quota checks are single conditional {@code UPDATE}s, so concurrent requests on one session
 * cannot overspend it. Session creation is serialised with a transaction-scoped advisory lock so the
 * active-session cap holds under concurrency.
 */
@Repository
public class DemoSessions {

    public record Session(UUID id, Instant expiresAt, int runsStarted, int faultsInjected) {}

    private static final long CREATE_LOCK = 0x4F52434845535452L; // arbitrary constant: "ORCHESTR"

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final OrchestrixProperties.Demo config;

    public DemoSessions(JdbcTemplate jdbc, PlatformTransactionManager transactionManager, OrchestrixProperties properties) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactionManager);
        this.config = properties.demo();
    }

    public Session create() {
        return tx.execute(status -> {
            jdbc.queryForObject("SELECT pg_advisory_xact_lock(?)", Object.class, CREATE_LOCK);
            // TTL cleanup: sessions expired for a day are deleted (their runs keep a NULL session).
            jdbc.update("DELETE FROM demo_sessions WHERE expires_at < now() - interval '1 day'");
            Integer active = jdbc.queryForObject("SELECT count(*) FROM demo_sessions WHERE expires_at > now()", Integer.class);
            if (active != null && active >= config.maxActiveSessions()) {
                throw new TooManyRequestsException("too many active demo sessions (limit " + config.maxActiveSessions()
                        + "); try again later");
            }
            UUID id = UUID.randomUUID();
            OffsetDateTime expires = jdbc.queryForObject(
                    "INSERT INTO demo_sessions (id, expires_at) VALUES (?, now() + make_interval(secs => ?)) RETURNING expires_at",
                    OffsetDateTime.class, id, config.sessionTtl().toMillis() / 1000.0);
            return new Session(id, expires.toInstant(), 0, 0);
        });
    }

    public Session get(UUID id) {
        List<Session> rows = jdbc.query(
                "SELECT id, expires_at, runs_started, faults_injected FROM demo_sessions WHERE id = ? AND expires_at > now()",
                (rs, i) -> new Session(rs.getObject("id", UUID.class), rs.getObject("expires_at", OffsetDateTime.class).toInstant(),
                        rs.getInt("runs_started"), rs.getInt("faults_injected")),
                id);
        if (rows.isEmpty()) {
            throw new UnauthorizedException("demo session missing or expired; create one with POST /api/v1/demo/sessions");
        }
        return rows.get(0);
    }

    /** Atomically spends {@code runs} from the session's run quota, or throws 401/429. */
    public void spendRuns(UUID id, int runs) {
        spend(id, "runs_started", runs, config.maxRunsPerSession(), "run");
    }

    /** Atomically spends one fault command from the session's quota, or throws 401/429. */
    public void spendFault(UUID id) {
        spend(id, "faults_injected", 1, config.maxFaultsPerSession(), "fault");
    }

    /** Gives back quota that was spent for an action that then did not happen. */
    public void refundFault(UUID id) {
        jdbc.update("UPDATE demo_sessions SET faults_injected = faults_injected - 1 WHERE id = ? AND faults_injected > 0", id);
    }

    private void spend(UUID id, String column, int amount, int limit, String what) {
        // column is one of two constants above, never user input.
        int updated = jdbc.update("UPDATE demo_sessions SET " + column + " = " + column + " + ? "
                + "WHERE id = ? AND expires_at > now() AND " + column + " + ? <= ?", amount, id, amount, limit);
        if (updated == 1) {
            return;
        }
        Session session = get(id); // throws 401 if missing or expired
        int used = column.equals("runs_started") ? session.runsStarted() : session.faultsInjected();
        throw new TooManyRequestsException("demo session " + what + " quota exhausted: " + used + " of " + limit + " used");
    }

    public Map<String, Integer> limits() {
        return Map.of(
                "maxRunsPerSession", config.maxRunsPerSession(),
                "maxRunsPerRequest", config.maxRunsPerRequest(),
                "maxFaultsPerSession", config.maxFaultsPerSession(),
                "maxActiveSessions", config.maxActiveSessions(),
                "maxActiveRuns", config.maxActiveRuns());
    }
}
