package com.etldsl.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
final class RequestBoundary extends OncePerRequestFilter {
    static final int MAX_BODY = 256 * 1024;
    private final ObjectMapper json;
    private final Set<String> origins;

    RequestBoundary(ObjectMapper json, @Value("${etl.web.origins:http://localhost:4200,http://127.0.0.1:4200}") String configured) {
        this.json = json;
        origins = Arrays.stream(configured.split(",")).map(String::trim).filter(value -> !value.isEmpty())
                .peek(value -> {
                    if (!value.matches("https?://(?:localhost|127\\.0\\.0\\.1|\\[::1\\])(?::[0-9]{1,5})?")) {
                        throw new IllegalArgumentException("Only explicit loopback browser origins are supported.");
                    }
                }).collect(Collectors.toUnmodifiableSet());
    }

    @Override protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        response.setHeader("Cache-Control", "no-store");
        response.setHeader("X-Content-Type-Options", "nosniff");
        response.addHeader("Vary", "Origin");
        String host = request.getHeader("Host");
        if (host == null || !host.matches("(?i)(localhost|127\\.0\\.0\\.1|\\[::1\\])(?::[0-9]{1,5})?")) {
            reject(response, 403, "UNTRUSTED_HOST", "Use a loopback host to access the local API.");
            return;
        }
        String origin = request.getHeader("Origin");
        String own = request.getScheme() + "://" + host.toLowerCase(java.util.Locale.ROOT);
        if (origin != null && !own.equals(origin) && !origins.contains(origin)
                || origin == null && "cross-site".equals(request.getHeader("Sec-Fetch-Site"))) {
            reject(response, 403, "UNTRUSTED_ORIGIN", "This browser origin is not permitted.");
            return;
        }
        if (origin != null) response.setHeader("Access-Control-Allow-Origin", origin);
        if ("OPTIONS".equals(request.getMethod()) && origin != null) {
            String method = request.getHeader("Access-Control-Request-Method");
            String headers = request.getHeader("Access-Control-Request-Headers");
            if (!"GET".equals(method) && !"POST".equals(method) || headers != null && !headers.trim().equalsIgnoreCase("content-type")) {
                reject(response, 403, "UNTRUSTED_ORIGIN", "The requested cross-origin method or header is not permitted.");
                return;
            }
            response.setHeader("Access-Control-Allow-Methods", "GET, POST");
            response.setHeader("Access-Control-Allow-Headers", "Content-Type");
            response.setStatus(204);
            return;
        }
        if (!"POST".equals(request.getMethod())) {
            chain.doFilter(request, response);
            return;
        }
        if (request.getRequestURI().equals(request.getContextPath() + "/api" + Workspace.DATASET_UPLOAD_PATH)) {
            if (request.getHeader("Content-Encoding") != null
                    || !MediaType.APPLICATION_OCTET_STREAM_VALUE.equalsIgnoreCase(request.getContentType())) {
                reject(response, 415, "INVALID_REQUEST", "Send the original file as an uncompressed upload.");
                return;
            }
            if (request.getContentLengthLong() > Workspace.MAX_DATASET_BYTES) {
                var limit = Workspace.datasetSizeLimit();
                reject(response, limit.status, limit.category, limit.getMessage());
                return;
            }
            chain.doFilter(request, response);
            return;
        }
        if (!isJson(request)) {
            reject(response, 415, "INVALID_REQUEST", "Send an uncompressed UTF-8 application/json body.");
            return;
        }
        if (request.getContentLengthLong() > MAX_BODY) {
            reject(response, 413, "REQUEST_LIMIT", "The request exceeds 256 KiB.");
            return;
        }
        byte[] body = request.getInputStream().readNBytes(MAX_BODY + 1);
        if (body.length > MAX_BODY) {
            reject(response, 413, "REQUEST_LIMIT", "The request exceeds 256 KiB.");
            return;
        }
        chain.doFilter(new Body(request, body), response);
    }

    private boolean isJson(HttpServletRequest request) {
        if (request.getHeader("Content-Encoding") != null || request.getContentType() == null) return false;
        try {
            var type = MediaType.parseMediaType(request.getContentType());
            return type.getType().equalsIgnoreCase("application") && type.getSubtype().equalsIgnoreCase("json")
                    && (type.getCharset() == null || type.getCharset().equals(StandardCharsets.UTF_8));
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private void reject(HttpServletResponse response, int status, String category, String message) throws IOException {
        response.setStatus(status);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        json.writeValue(response.getOutputStream(), new ApiModels.Failure(List.of(
                new ApiModels.Diagnostic(category, message, null, null, null, null))));
    }

    private static final class Body extends HttpServletRequestWrapper {
        private final ByteArrayInputStream data;
        Body(HttpServletRequest request, byte[] bytes) {
            super(request);
            data = new ByteArrayInputStream(bytes);
        }
        @Override public ServletInputStream getInputStream() {
            return new ServletInputStream() {
                @Override public int read() { return data.read(); }
                @Override public int read(byte[] b, int off, int len) { return data.read(b, off, len); }
                @Override public boolean isFinished() { return data.available() == 0; }
                @Override public boolean isReady() { return true; }
                @Override public void setReadListener(ReadListener listener) {
                    throw new UnsupportedOperationException("Request reads are synchronous.");
                }
            };
        }
        @Override public BufferedReader getReader() {
            return new BufferedReader(new InputStreamReader(getInputStream(), StandardCharsets.UTF_8));
        }
    }
}
