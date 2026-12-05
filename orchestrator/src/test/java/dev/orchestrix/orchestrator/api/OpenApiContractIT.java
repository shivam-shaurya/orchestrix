package dev.orchestrix.orchestrator.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.orchestrix.orchestrator.OrchestratorApplication;
import dev.orchestrix.orchestrator.support.DatabaseTest;
import dev.orchestrix.orchestrator.support.Http;
import java.io.InputStream;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import org.yaml.snakeyaml.Yaml;

/** Keeps {@code static/openapi.yaml} and the implemented {@code /api/v1} routes identical (paths and methods). */
@SpringBootTest(classes = OrchestratorApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class OpenApiContractIT extends DatabaseTest {

    @Autowired @Qualifier("requestMappingHandlerMapping") RequestMappingHandlerMapping mappings;
    @Autowired Environment environment;

    @Test
    @SuppressWarnings("unchecked")
    void documentedRoutesEqualImplementedRoutes() throws Exception {
        Set<String> implemented = new TreeSet<>();
        mappings.getHandlerMethods().keySet().forEach(info -> info.getPatternValues().stream()
                .filter(path -> path.startsWith("/api/v1"))
                .forEach(path -> info.getMethodsCondition().getMethods()
                        .forEach(method -> implemented.add(method.name() + " " + path))));

        Set<String> documented = new TreeSet<>();
        try (InputStream in = getClass().getResourceAsStream("/static/openapi.yaml")) {
            Map<String, Object> spec = new Yaml().load(in);
            ((Map<String, Map<String, Object>>) spec.get("paths")).forEach((path, operations) ->
                    operations.keySet().forEach(method -> documented.add(method.toUpperCase() + " " + path)));
        }
        assertThat(documented).isEqualTo(implemented);

        // And it is served for clients and the console.
        Http http = new Http(environment.getProperty("local.server.port"));
        assertThat(http.get("/openapi.yaml").raw()).startsWith("openapi: 3.1.0");
    }
}
