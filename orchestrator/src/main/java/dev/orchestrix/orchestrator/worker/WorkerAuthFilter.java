package dev.orchestrix.orchestrator.worker;

import dev.orchestrix.contracts.WorkerProtocol;
import dev.orchestrix.orchestrator.config.OrchestrixProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Guards {@code /internal/**} (worker protocol) with a shared secret compared in constant time.
 * Public {@code /api/**} routes are unaffected. This is service-to-service authentication for a
 * private network, not user authentication.
 */
@Component
public class WorkerAuthFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(WorkerAuthFilter.class);
    static final String DEV_TOKEN = "dev-only-insecure-worker-token";

    private final byte[] expected;

    public WorkerAuthFilter(OrchestrixProperties properties) {
        String token = properties.worker().token();
        if (token == null || token.length() < 16) {
            throw new IllegalStateException("orchestrix.worker.token must be at least 16 characters");
        }
        if (DEV_TOKEN.equals(token)) {
            log.warn("Using the built-in development worker token; set ORCHESTRIX_WORKER_TOKEN outside local development");
        }
        this.expected = token.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !request.getRequestURI().startsWith(WorkerProtocol.BASE + "/");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String presented = request.getHeader(WorkerProtocol.TOKEN_HEADER);
        if (presented == null || !MessageDigest.isEqual(expected, presented.getBytes(StandardCharsets.UTF_8))) {
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setContentType("application/problem+json");
            response.getWriter().write("{\"status\":401,\"title\":\"Unauthorized\",\"detail\":\"missing or invalid worker token\"}");
            return;
        }
        chain.doFilter(request, response);
    }
}
