package dev.orchestrix.bench;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Real processes for one trial: a fresh database on the shared embedded PostgreSQL server, one
 * orchestrator JVM (boot jar) and N worker JVMs. Process output goes to {@code <out>/logs/}.
 */
final class BenchCluster implements AutoCloseable {

    static final String TOKEN = "bench-worker-token-0123456789abcdef";
    static final boolean DURABLE = Boolean.getBoolean("orchestrix.bench.durable");
    private static EmbeddedPostgres server;
    private static int databases;

    final String trialId;
    final String dbUrl;
    final int port = freePort();
    private final Path logDir;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final List<Process> processes = new ArrayList<>();
    private final Map<String, Process> workers = new LinkedHashMap<>();
    private Process orchestrator;
    private List<String> orchestratorCommand;

    BenchCluster(String trialId, Path outDir) throws Exception {
        this.trialId = trialId;
        this.logDir = outDir.resolve("logs");
        Files.createDirectories(logDir);
        String db;
        synchronized (BenchCluster.class) {
            if (server == null) {
                // pg_stat_statements: per-statement timing for the database-side profile. The
                // embedded server runs with fsync and synchronous_commit off unless DURABLE is set.
                EmbeddedPostgres.Builder builder = EmbeddedPostgres.builder()
                        .setServerConfig("shared_preload_libraries", "pg_stat_statements")
                        .setServerConfig("max_connections", "200");
                if (DURABLE) {
                    builder.setServerConfig("fsync", "on").setServerConfig("synchronous_commit", "on")
                            .setServerConfig("full_page_writes", "on");
                }
                server = builder.start();
            }
            db = "bench_" + (++databases);
        }
        try (Connection c = server.getPostgresDatabase().getConnection(); Statement s = c.createStatement()) {
            s.execute("CREATE DATABASE " + db);
        }
        dbUrl = server.getJdbcUrl("postgres", db);
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
        }
    }

    Connection connect() throws SQLException {
        return DriverManager.getConnection(dbUrl, "postgres", "postgres");
    }

    static Map<String, Object> serverSettings() throws SQLException {
        Map<String, Object> settings = new LinkedHashMap<>();
        try (Connection c = server.getPostgresDatabase().getConnection(); Statement s = c.createStatement()) {
            for (String name : List.of("server_version", "shared_buffers", "max_connections", "fsync", "synchronous_commit", "full_page_writes", "wal_sync_method",
                    "wal_level", "work_mem", "shared_preload_libraries")) {
                try (var rs = s.executeQuery("SHOW " + name)) {
                    rs.next();
                    settings.put(name, rs.getString(1));
                }
            }
        }
        return settings;
    }

    /** Pid of the postmaster (first line of {@code postmaster.pid}), so the sampler can include its children. */
    static long postmasterPid() throws SQLException, IOException {
        try (Connection c = server.getPostgresDatabase().getConnection(); Statement s = c.createStatement();
                var rs = s.executeQuery("SHOW data_directory")) {
            rs.next();
            return Long.parseLong(Files.readAllLines(Path.of(rs.getString(1), "postmaster.pid")).get(0).trim());
        }
    }

    URI baseUrl() {
        return URI.create("http://localhost:" + port);
    }

    void startOrchestrator(List<String> jvmArgs, List<String> appArgs) throws Exception {
        List<String> command = new ArrayList<>(List.of(java(), "-Xmx512m"));
        command.addAll(jvmArgs);
        command.addAll(List.of("-jar", System.getProperty("orchestrix.bench.orchestratorJar"), "--server.port=" + port,
                "--spring.datasource.url=" + dbUrl, "--logging.level.root=WARN",
                "--logging.level.dev.orchestrix=INFO"));
        command.addAll(appArgs);
        orchestratorCommand = command;
        orchestrator = launch("orchestrator", command, Map.of("ORCHESTRIX_WORKER_TOKEN", TOKEN));
        awaitHealthy(Duration.ofSeconds(90));
    }

    /** Starts the orchestrator again with the same command (after a kill). Returns ms until healthy. */
    long restartOrchestrator() throws Exception {
        long start = System.nanoTime();
        orchestrator = launch("orchestrator", orchestratorCommand, Map.of("ORCHESTRIX_WORKER_TOKEN", TOKEN));
        awaitHealthy(Duration.ofSeconds(90));
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private void awaitHealthy(Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (!orchestrator.isAlive()) {
                throw new IllegalStateException("orchestrator exited with " + orchestrator.exitValue() + "; see " + log("orchestrator"));
            }
            try {
                if (get("/actuator/health").statusCode() == 200) {
                    return;
                }
            } catch (IOException notYet) {
                // still starting
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("orchestrator not healthy in " + timeout + "; see " + log("orchestrator"));
    }

    Process orchestratorProcess() {
        return orchestrator;
    }

    /** SIGKILL: no shutdown hooks. */
    void killOrchestrator() throws InterruptedException {
        orchestrator.destroyForcibly();
        orchestrator.waitFor(10, TimeUnit.SECONDS);
    }

    /** SIGTERM and wait, so a flight recording is written. */
    void stopOrchestrator() throws InterruptedException {
        orchestrator.destroy();
        if (!orchestrator.waitFor(60, TimeUnit.SECONDS)) {
            orchestrator.destroyForcibly();
        }
    }

    Process startWorker(String name, int concurrency) throws Exception {
        String classpath = System.getProperty("orchestrix.bench.workerLib") + File.separator + "*";
        Map<String, String> env = new HashMap<>(Map.of(
                "ORCHESTRIX_ORCHESTRATOR_URL", baseUrl().toString(),
                "ORCHESTRIX_WORKER_NAME", name,
                "ORCHESTRIX_WORKER_CONCURRENCY", String.valueOf(concurrency),
                "ORCHESTRIX_WORKER_TOKEN", TOKEN));
        Process p = launch(name, List.of(java(), "-Xmx256m", "-cp", classpath, "dev.orchestrix.worker.WorkerMain"), env);
        workers.put(name, p);
        return p;
    }

    Map<String, Process> workers() {
        return workers;
    }

    HttpResponse<String> post(String path, String body, String idempotencyKey) throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(baseUrl().resolve(path))
                .timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (idempotencyKey != null) {
            request.header("Idempotency-Key", idempotencyKey);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    HttpResponse<String> get(String path) throws IOException, InterruptedException {
        return http.send(HttpRequest.newBuilder(baseUrl().resolve(path)).timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Override
    public void close() {
        for (Process p : processes) {
            p.destroy();
        }
        for (Process p : processes) {
            try {
                if (!p.waitFor(30, TimeUnit.SECONDS)) {
                    p.destroyForcibly();
                }
            } catch (InterruptedException e) {
                p.destroyForcibly();
                Thread.currentThread().interrupt();
            }
        }
    }

    private Process launch(String name, List<String> command, Map<String, String> env) throws IOException {
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(log(name)));
        builder.environment().putAll(env);
        Process process = builder.start();
        processes.add(process);
        return process;
    }

    File log(String name) {
        return logDir.resolve(trialId + "-" + name + ".log").toFile();
    }

    private static String java() {
        return ProcessHandle.current().info().command().orElse("java");
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
