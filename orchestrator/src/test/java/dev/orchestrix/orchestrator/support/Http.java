package dev.orchestrix.orchestrator.support;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Minimal JSON-over-HTTP helper for tests against a RANDOM_PORT server. */
public final class Http {

    public record Response(int status, JsonNode body, String raw) {}

    private static final JsonMapper JSON = new JsonMapper();
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final String base;

    public Http(String port) {
        this.base = "http://localhost:" + port;
    }

    public String base() {
        return base;
    }

    public Response call(String method, String path, String body, Map<String, String> headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(base + path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        headers.forEach(request::header);
        HttpResponse<String> response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
        String raw = response.body();
        JsonNode json = null;
        if (!raw.isEmpty() && (raw.startsWith("{") || raw.startsWith("["))) {
            json = JSON.readTree(raw);
        }
        return new Response(response.statusCode(), json, raw);
    }

    public Response get(String path) throws Exception {
        return call("GET", path, null, Map.of());
    }

    public Response post(String path, String body) throws Exception {
        return call("POST", path, body, Map.of());
    }

    public Response post(String path, String body, Map<String, String> headers) throws Exception {
        return call("POST", path, body, headers);
    }

    public HttpClient client() {
        return client;
    }
}
