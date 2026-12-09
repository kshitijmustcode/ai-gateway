package com.example.aigateway.auth;

import com.example.aigateway.metrics.GatewayMetricsService;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

import static java.nio.charset.StandardCharsets.UTF_8;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
final class ApiKeyAuthFilter extends OncePerRequestFilter {

    private static final String BEARER = "Bearer ";
    private final GatewayMetricsService metrics;
    private final Credential pro;
    private final Credential free;

    ApiKeyAuthFilter(GatewayMetricsService metrics,
                     @Value("${gateway.auth.pro-key}") String proKey,
                     @Value("${gateway.auth.pro-rpm}") int proRpm,
                     @Value("${gateway.auth.pro-tpm}") int proTpm,
                     @Value("${gateway.auth.free-key}") String freeKey,
                     @Value("${gateway.auth.free-rpm}") int freeRpm,
                     @Value("${gateway.auth.free-tpm}") int freeTpm) {
        if (!proKey.isBlank() && proKey.equals(freeKey)) {
            throw new IllegalArgumentException("Gateway Pro and Free API keys must be distinct");
        }
        this.metrics = metrics;
        pro = credential(proKey, new TenantContext("pro", proRpm, proTpm));
        free = credential(freeKey, new TenantContext("free", freeRpm, freeTpm));
        metrics.registerTenant(pro.tenant().tenantId());
        metrics.registerTenant(free.tenant().tenantId());
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !"POST".equals(request.getMethod())
                || !request.getRequestURI().equals(request.getContextPath() + "/v1/chat/completions");
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        var timing = metrics.startStreamTiming();
        var headers = request.getHeaders(HttpHeaders.AUTHORIZATION);
        String authorization = headers.hasMoreElements() ? headers.nextElement() : "";
        TenantContext tenant = headers.hasMoreElements() ? null : authenticate(authorization);
        if (tenant == null) {
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer");
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.getWriter().write("{\"error\":{\"message\":\"A valid gateway API key is required\",\"type\":\"authentication_error\"}}");
            return;
        }
        request.setAttribute(TenantContext.REQUEST_ATTRIBUTE, tenant);
        request.setAttribute(GatewayMetricsService.TIMING_ATTRIBUTE, timing);
        chain.doFilter(request, new HttpServletResponseWrapper(response) {
            @Override
            public void flushBuffer() throws IOException {
                super.flushBuffer();
                String contentType = getContentType();
                if (getStatus() == SC_OK && contentType != null
                        && contentType.startsWith(MediaType.TEXT_EVENT_STREAM_VALUE)) {
                    timing.firstChunkFlushed();
                }
            }
        });
    }

    private TenantContext authenticate(String authorization) {
        if (!authorization.regionMatches(true, 0, BEARER, 0, BEARER.length())
                || authorization.length() == BEARER.length()) {
            return null;
        }
        String token = authorization.substring(BEARER.length());
        if (token.chars().anyMatch(character -> character <= ' ' || character == ',' || character >= 127)) {
            return null;
        }
        byte[] digest = digest(token);
        boolean proMatch = pro.matches(digest);
        boolean freeMatch = free.matches(digest);
        return proMatch ? pro.tenant() : freeMatch ? free.tenant() : null;
    }

    private static Credential credential(String key, TenantContext tenant) {
        if (tenant.rpmLimit() <= 0 || tenant.tpmLimit() <= 0) {
            throw new IllegalArgumentException("Gateway tenant limits must be positive");
        }
        return new Credential(digest(key), !key.isBlank(), tenant);
    }

    private static byte[] digest(String key) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(key.getBytes(UTF_8));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    private record Credential(byte[] digest, boolean enabled, TenantContext tenant) {
        boolean matches(byte[] candidate) {
            return MessageDigest.isEqual(digest, candidate) && enabled;
        }
    }
}
