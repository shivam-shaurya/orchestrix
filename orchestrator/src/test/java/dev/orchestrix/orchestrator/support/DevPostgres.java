package dev.orchestrix.orchestrator.support;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.File;

/**
 * Local development database: a real PostgreSQL server on port 54329 whose data directory
 * persists between runs, so the orchestrator can be stopped and restarted against the same state.
 * Started by {@code ./gradlew :orchestrator:devPostgres}. Synthetic demo data only.
 */
public final class DevPostgres {

    public static final int PORT = 54329;

    private DevPostgres() {}

    public static void main(String[] args) throws Exception {
        File dataDir = new File(args.length > 0 ? args[0] : "build/dev-postgres");
        boolean existing = new File(dataDir, "PG_VERSION").exists();
        EmbeddedPostgres pg = EmbeddedPostgres.builder()
                .setPort(PORT)
                .setDataDirectory(dataDir)
                .setCleanDataDirectory(false)
                .start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                pg.close();
            } catch (Exception ignored) {
                // exiting
            }
        }));
        System.out.printf("PostgreSQL ready (%s data dir %s): %s%n",
                existing ? "reused" : "new", dataDir, pg.getJdbcUrl("postgres", "postgres"));
        Thread.currentThread().join();
    }
}
