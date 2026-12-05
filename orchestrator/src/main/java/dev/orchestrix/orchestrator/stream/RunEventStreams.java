package dev.orchestrix.orchestrator.stream;

import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import dev.orchestrix.orchestrator.error.TooManyRequestsException;
import dev.orchestrix.orchestrator.run.RunQueries;
import dev.orchestrix.orchestrator.run.RunViews.EventView;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Server-sent event streams of a run's <em>durable</em> event history.
 *
 * <p><b>Ordering and resume:</b> each SSE event's id is the per-run sequence number. Events are
 * read from {@code workflow_events} with {@code seq > cursor} in sequence order, so a stream never
 * skips or repeats an event, and a client reconnecting with {@code Last-Event-ID} (which browsers'
 * {@code EventSource} sends automatically) resumes exactly after the last event it saw. Sequence
 * numbers are allocated under the run lock, so per-run commit order equals sequence order; nothing
 * is assumed about ordering across runs.
 *
 * <p><b>Delivery:</b> one poller thread checks every subscription each {@code pollInterval}. This
 * costs one small indexed query per stream per interval; {@code LISTEN/NOTIFY} would cut latency
 * and load but adds a dedicated connection and its own failure modes. When the run is terminal and
 * every event has been sent, an {@code end} event is sent and the stream completes. Idle streams get
 * a comment line every {@code keepAlive} so proxies do not time them out.
 */
@Component
public class RunEventStreams implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(RunEventStreams.class);
    private static final int BATCH = 200;
    private static final long TIMEOUT_MS = Duration.ofMinutes(30).toMillis();

    private final RunQueries queries;
    private final OrchestrixProperties.Streams config;
    private final Map<SseEmitter, Subscription> subscriptions = new ConcurrentHashMap<>();
    private ScheduledExecutorService poller;
    private volatile boolean running;

    private static final class Subscription {
        final UUID runId;
        final SseEmitter emitter;
        long cursor;
        long lastSentNanos = System.nanoTime();

        Subscription(UUID runId, SseEmitter emitter, long cursor) {
            this.runId = runId;
            this.emitter = emitter;
            this.cursor = cursor;
        }
    }

    public RunEventStreams(RunQueries queries, OrchestrixProperties properties) {
        this.queries = queries;
        this.config = properties.streams();
    }

    /** Opens a stream of events with {@code seq > afterSeq}. Throws 429 beyond the connection limit. */
    public SseEmitter open(UUID runId, long afterSeq) {
        if (subscriptions.size() >= config.maxConnections()) {
            throw new TooManyRequestsException("too many open event streams (limit " + config.maxConnections() + ")");
        }
        SseEmitter emitter = new SseEmitter(TIMEOUT_MS);
        Subscription subscription = new Subscription(runId, emitter, Math.max(0, afterSeq));
        emitter.onCompletion(() -> subscriptions.remove(emitter));
        emitter.onTimeout(() -> subscriptions.remove(emitter));
        emitter.onError(e -> subscriptions.remove(emitter));
        subscriptions.put(emitter, subscription);
        return emitter;
    }

    public int openStreams() {
        return subscriptions.size();
    }

    private void pollAll() {
        for (Subscription subscription : subscriptions.values()) {
            try {
                poll(subscription);
            } catch (IOException | IllegalStateException e) {
                // Client went away or the emitter already completed.
                subscriptions.remove(subscription.emitter);
            } catch (RuntimeException e) {
                // Database trouble: keep the stream open and try again next tick.
                log.debug("Event stream poll failed for run {}: {}", subscription.runId, e.toString());
            }
        }
    }

    private void poll(Subscription s) throws IOException {
        // Status first: if the run was already terminal, every event of its final transition is
        // committed and will be in the read below.
        Optional<String> status = queries.status(s.runId);
        if (status.isEmpty()) {
            s.emitter.send(SseEmitter.event().name("end").data("deleted"));
            finish(s);
            return;
        }
        List<EventView> events = queries.events(s.runId, s.cursor, BATCH);
        for (EventView event : events) {
            s.emitter.send(SseEmitter.event().id(Long.toString(event.seq())).name("workflow-event")
                    .data(event, MediaType.APPLICATION_JSON));
            s.cursor = event.seq();
            s.lastSentNanos = System.nanoTime();
        }
        boolean terminal = status.get().equals("SUCCEEDED") || status.get().equals("FAILED");
        if (terminal && events.size() < BATCH) {
            s.emitter.send(SseEmitter.event().name("end").data(status.get()));
            finish(s);
        } else if (System.nanoTime() - s.lastSentNanos > config.keepAlive().toNanos()) {
            s.emitter.send(SseEmitter.event().comment("keep-alive"));
            s.lastSentNanos = System.nanoTime();
        }
    }

    private void finish(Subscription s) {
        subscriptions.remove(s.emitter);
        s.emitter.complete();
    }

    @Override
    public synchronized void start() {
        poller = Executors.newSingleThreadScheduledExecutor(r -> Thread.ofPlatform().name("event-streams").daemon(true).unstarted(r));
        long interval = config.pollInterval().toMillis();
        poller.scheduleWithFixedDelay(this::pollAll, interval, interval, TimeUnit.MILLISECONDS);
        running = true;
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (poller != null) {
            poller.shutdownNow();
        }
        for (SseEmitter emitter : subscriptions.keySet()) {
            emitter.complete(); // clients reconnect with Last-Event-ID to another or restarted instance
        }
        subscriptions.clear();
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
