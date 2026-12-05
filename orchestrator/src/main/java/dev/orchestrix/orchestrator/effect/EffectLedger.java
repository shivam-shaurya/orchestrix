package dev.orchestrix.orchestrator.effect;

import dev.orchestrix.orchestrator.config.JsonCodec;
import dev.orchestrix.orchestrator.error.ConflictException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * A simulated external service with idempotency keys, standing in for something like a payment
 * provider. It exists to show, and to test, that a task retried after a crash does not repeat its
 * side effect: the handler sends the task's stable idempotency key, the first request performs the
 * "effect" (inserts a row with a generated result), and every later request with the same key and
 * the same request body replays that result. The same key with a different body is refused.
 *
 * <p>Nothing real happens here: no money moves and nothing leaves the database.
 *
 * <p><b>Concurrency:</b> {@code INSERT ... ON CONFLICT DO NOTHING} on the primary key decides the
 * winner atomically. A concurrent loser waits for the winner to commit, inserts nothing, and then
 * reads the winner's row (READ COMMITTED takes a fresh snapshot per statement).
 */
@Repository
public class EffectLedger {

    /** Effect types this simulated service accepts. */
    public static final List<String> TYPES = List.of("payment_demo", "reserve_stock_demo");

    public record Outcome(Map<String, Object> result, boolean replayed, int requestCount) {}

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final JsonCodec json;

    public EffectLedger(JdbcTemplate jdbc, PlatformTransactionManager transactionManager, JsonCodec json) {
        this.jdbc = jdbc;
        this.tx = new TransactionTemplate(transactionManager);
        this.json = json;
    }

    public Outcome apply(String effectKey, String effectType, Map<String, Object> request) {
        String hash = json.sha256Canonical(Map.of("type", effectType, "request", request));
        return tx.execute(status -> {
            Map<String, Object> result = perform(effectKey, effectType, request);
            int inserted = jdbc.update("""
                    INSERT INTO demo_effects (effect_key, effect_type, request_hash, result)
                    VALUES (?, ?, ?, ?::jsonb) ON CONFLICT (effect_key) DO NOTHING""",
                    effectKey, effectType, hash, json.write(result));
            if (inserted == 1) {
                return new Outcome(result, false, 1);
            }
            List<Map<String, Object>> rows = jdbc.queryForList("""
                    UPDATE demo_effects SET request_count = request_count + 1, last_requested_at = now()
                    WHERE effect_key = ? AND request_hash = ?
                    RETURNING result::text AS result, request_count""", effectKey, hash);
            if (rows.isEmpty()) {
                throw new ConflictException("effect key '" + effectKey + "' was already used with a different request");
            }
            Map<String, Object> existing = rows.get(0);
            return new Outcome(json.readMap((String) existing.get("result")), true,
                    ((Number) existing.get("request_count")).intValue());
        });
    }

    /** The simulated effect: a fresh identifier, so a repeated effect would be visible as a different id. */
    private static Map<String, Object> perform(String effectKey, String effectType, Map<String, Object> request) {
        Map<String, Object> result = new LinkedHashMap<>();
        switch (effectType) {
            case "payment_demo" -> {
                result.put("paymentId", "pay_sim_" + UUID.randomUUID());
                result.put("status", "SIMULATED_CAPTURED");
            }
            case "reserve_stock_demo" -> {
                result.put("reservationId", "rsv_sim_" + UUID.randomUUID());
                result.put("status", "SIMULATED_RESERVED");
            }
            default -> throw new IllegalArgumentException("unknown effect type " + effectType);
        }
        result.put("effectKey", effectKey);
        result.put("orderId", request.get("orderId"));
        return result;
    }
}
