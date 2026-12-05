package dev.orchestrix.it;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Starts and kills real processes: one orchestrator JVM (boot jar) and N worker JVMs (installed
 * distribution), all against one fresh database on an embedded PostgreSQL server. Process output
 * goes to {@code integration-tests/build/it-logs}.
 */
final class Cluster implements AutoCloseable {

    static final String TOKEN = "it-worker-token-0123456789abcdef";
    private static final AtomicInteger DATABASES = new AtomicInteger();
    private static EmbeddedPostgres server;

    private final String testName;
    private final String dbUrl;
    private final int port = freePort();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final List<Process> processes = new ArrayList<>();
    private Process orchestrator;

    /** A cluster on a database the caller manages (for example a server the test stops and restarts). */
    Cluster(String testName, String dbUrl) {
        this.testName = testName;
        this.dbUrl = dbUrl;
    }

    Cluster(String testName) throws Exception {
        this.testName = testName;
        synchronized (Cluster.class) {
            if (server == null) {
                server = EmbeddedPostgres.builder().start();
            }
            String db = "orchestrix_it_" + DATABASES.incrementAndGet();
            try (Connection c = server.getPostgresDatabase().getConnection(); Statement s = c.createStatement()) {
                s.execute("CREATE DATABASE " + db);
            }
            dbUrl = server.getJdbcUrl("postgres", db);
        }
    }

    URI baseUrl() {
        return URI.create("http://localhost:" + port);
    }

    /** @param extraArgs additional Spring Boot arguments such as {@code --orchestrix.lease.duration=2s} */
    void startOrchestrator(String... extraArgs) throws Exception {
        List<String> command = new ArrayList<>(List.of(java(), "-Xmx384m", "-jar", System.getProperty("orchestrix.it.orchestratorJar"),
                "--server.port=" + port, "--spring.datasource.url=" + dbUrl));
        command.addAll(List.of(extraArgs));
        orchestrator = launch("orchestrator", command, Map.of("ORCHESTRIX_WORKER_TOKEN", TOKEN));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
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
            Thread.sleep(200);
        }
        throw new IllegalStateException("orchestrator not healthy in 60s; see " + log("orchestrator"));
    }

    /** SIGKILL: no shutdown hooks, no graceful stop. */
    void killOrchestrator() throws InterruptedException {
        orchestrator.destroyForcibly();
        orchestrator.waitFor(10, TimeUnit.SECONDS);
    }

    Process startWorker(String name, int concurrency) throws Exception {
        return startWorker(name, concurrency, Map.of());
    }

    /** @param extraEnv for example ORCHESTRIX_WORKER_CAPABILITIES or ORCHESTRIX_WORKER_FAULTS */
    Process startWorker(String name, int concurrency, Map<String, String> extraEnv) throws Exception {
        String classpath = System.getProperty("orchestrix.it.workerLib") + File.separator + "*";
        Map<String, String> env = new java.util.HashMap<>(Map.of(
                "ORCHESTRIX_ORCHESTRATOR_URL", baseUrl().toString(),
                "ORCHESTRIX_WORKER_NAME", name,
                "ORCHESTRIX_WORKER_CONCURRENCY", String.valueOf(concurrency),
                "ORCHESTRIX_WORKER_TOKEN", TOKEN));
        env.putAll(extraEnv);
        return launch(name, List.of(java(), "-Xmx128m", "-cp", classpath, "dev.orchestrix.worker.WorkerMain"), env);
    }

    HttpResponse<String> post(String path, String body, String idempotencyKey) throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(baseUrl().resolve(path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (idempotencyKey != null) {
            request.header("Idempotency-Key", idempotencyKey);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    HttpResponse<String> get(String path) throws IOException, InterruptedException {
        return http.send(HttpRequest.newBuilder(baseUrl().resolve(path)).timeout(Duration.ofSeconds(5)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    String queryString(String sql, Object... args) throws SQLException {
        try (Connection c = DriverManager.getConnection(dbUrl, "postgres", "postgres");
                PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1, args[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    long queryLong(String sql, Object... args) throws SQLException {
        try (Connection c = DriverManager.getConnection(dbUrl, "postgres", "postgres");
                PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1, args[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    void awaitCondition(String description, Duration timeout, Check check) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (check.ok()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("timed out waiting for: " + description + " (logs in " + logDir() + ")");
    }

    interface Check {
        boolean ok() throws Exception;
    }

    @Override
    public void close() {
        for (Process p : processes) {
            p.destroy();
        }
        for (Process p : processes) {
            try {
                if (!p.waitFor(15, TimeUnit.SECONDS)) {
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

    private File logDir() {
        File dir = new File(System.getProperty("orchestrix.it.logDir"));
        dir.mkdirs();
        return dir;
    }

    File log(String name) {
        return new File(logDir(), testName + "-" + name + ".log");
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

    static String sqlServerVersion() throws SQLException {
        try (Connection c = server.getPostgresDatabase().getConnection(); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SHOW server_version")) {
            rs.next();
            return rs.getString(1);
        }
    }
}
