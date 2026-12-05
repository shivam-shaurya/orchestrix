package dev.orchestrix.orchestrator.support;

import dev.orchestrix.engine.demo.DemoCatalog;
import java.util.ArrayList;
import java.util.List;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Base for Spring tests: a fresh database on the embedded server, the test task-type catalogue and
 * a test worker token.
 */
public abstract class DatabaseTest {

    public static final String WORKER_TOKEN = "test-worker-token-0123456789";

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        String url = TestDatabases.newDatabaseUrl();
        registry.add("spring.datasource.url", () -> url);
        List<String> types = new ArrayList<>(TestHandlers.TYPES);
        types.addAll(DemoCatalog.simulatedHandlers().types()); // demo workflows may be registered by tests
        registry.add("orchestrix.task-types", () -> String.join(",", types));
        registry.add("orchestrix.worker.token", () -> WORKER_TOKEN);
        registry.add("orchestrix.demo.register-predefined", () -> "false");
        // Tests drive the reaper explicitly (RunStore.reapExpired) so lease expiry is deterministic.
        registry.add("orchestrix.reaper.enabled", () -> "false");
    }
}
