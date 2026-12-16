package tunnel.quic.panel;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import tunnel.quic.bootstrap.Settings;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPOutputStream;

/**
 * 只读观测面板：JDK HttpServer + 独立 daemon 线程 + 单线程定时采样 + SSE。
 * 页面与脚本来自 classpath，不依赖外网；HTTP 线程不接触隧道状态。R10
 */
public final class PanelServer implements AutoCloseable {
    private static final int MAX_SSE = 16;
    private static final int GZIP_THRESHOLD = 512;
    private static final String CSP = "default-src 'self'; img-src 'self' data:; "
            + "style-src 'self' 'unsafe-inline'; script-src 'self'; connect-src 'self'; "
            + "base-uri 'none'; form-action 'none'";

    private static final class Asset {
        final byte[] body;
        final String etag;
        final String type;

        Asset(byte[] body, String etag, String type) {
            this.body = body;
            this.etag = etag;
            this.type = type;
        }
    }

    private final HttpServer server;
    private final PanelSource source;
    private final byte[] token;
    private final int refreshMillis;
    private final long startedAt;
    private final Map<String, Asset> assets;
    private final ExecutorService http;
    private final ScheduledExecutorService publisher;
    private final Object monitor = new Object();
    private final AtomicBoolean sampling = new AtomicBoolean();
    private final AtomicInteger sseClients = new AtomicInteger();
    private final AtomicLong sequence = new AtomicLong();
    private volatile byte[] latest;
    private volatile long publishedAt;
    private volatile long revision;
    private volatile boolean running = true;

    private PanelServer(Settings.Panel config, PanelSource source) throws IOException {
        this.source = source;
        this.token = config.token == null ? null : config.token.getBytes(StandardCharsets.UTF_8);
        this.refreshMillis = config.refreshMillis;
        this.startedAt = source.startedAt();
        this.assets = loadAssets();
        this.http = new ThreadPoolExecutor(2, 32, 60, TimeUnit.SECONDS,
                new java.util.concurrent.SynchronousQueue<>(), daemon("panel-http"),
                new ThreadPoolExecutor.AbortPolicy());
        this.server = HttpServer.create(config.listen, 0);
        this.server.setExecutor(http);
        this.server.createContext("/", this::handle);
        this.publisher = Executors.newSingleThreadScheduledExecutor(daemon("panel-sample"));
        this.publisher.scheduleWithFixedDelay(() -> {
            if (running) sample();
        }, 0, refreshMillis, TimeUnit.MILLISECONDS);
    }

    public static PanelServer start(Settings.Panel config, PanelSource source) throws IOException {
        PanelServer panel = new PanelServer(config, source);
        panel.server.start();
        System.out.println("panel=LISTENING role=" + source.role()
                + " listen=" + PanelSnapshots.address(panel.address()));
        return panel;
    }

    public InetSocketAddress address() {
        return server.getAddress();
    }

    private static Map<String, Asset> loadAssets() throws IOException {
        Map<String, Asset> assets = new LinkedHashMap<>();
        assets.put("/", asset("index.html", "text/html; charset=utf-8"));
        assets.put("/app.js", asset("app.js", "text/javascript; charset=utf-8"));
        assets.put("/style.css", asset("style.css", "text/css; charset=utf-8"));
        assets.put("/favicon.svg", asset("favicon.svg", "image/svg+xml"));
        return assets;
    }

    private static Asset asset(String name, String type) throws IOException {
        try (InputStream input = PanelServer.class.getResourceAsStream("/panel/" + name)) {
            if (input == null) throw new IllegalStateException("missing panel resource " + name);
            byte[] body = input.readAllBytes();
            return new Asset(body, etag(body), type);
        }
    }

    private static String etag(byte[] body) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(body);
            StringBuilder hex = new StringBuilder(16);
            for (int i = 0; i < 8; i++) hex.append(String.format(Locale.ROOT, "%02x", hash[i]));
            return "\"" + hex + "\"";
        } catch (Exception error) {
            throw new IllegalStateException("etag", error);
        }
    }

    private static ThreadFactory daemon(String prefix) {
        AtomicInteger counter = new AtomicInteger();
        return task -> {
            Thread thread = new Thread(task, prefix + "-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    private void handle(HttpExchange exchange) {
        boolean streaming = false;
        try {
            String path = exchange.getRequestURI().getPath();
            if (!"GET".equals(exchange.getRequestMethod())) {
                exchange.getResponseHeaders().set("Allow", "GET");
                send(exchange, 405, PanelSnapshots.json(error("method_not_allowed")),
                        "application/json; charset=utf-8", false);
                return;
            }
            if (!authorized(exchange)) {
                send(exchange, 401, PanelSnapshots.json(error("unauthorized")),
                        "application/json; charset=utf-8", false);
                return;
            }
            if (token != null && "/".equals(path)) {
                // 浏览器打开页面后，静态资源与 EventSource 不会自动携带 query token。
                exchange.getResponseHeaders().set("Set-Cookie",
                        "panel_token=" + cookieToken(token) + "; Path=/; HttpOnly; SameSite=Strict");
            }
            if ("/api/health".equals(path)) {
                Map<String, Object> health = new LinkedHashMap<>();
                health.put("status", "ok");
                health.put("role", source.role());
                health.put("uptimeMillis", Math.max(0, System.currentTimeMillis() - startedAt));
                send(exchange, 200, PanelSnapshots.json(health),
                        "application/json; charset=utf-8", false);
                return;
            }
            if ("/api/snapshot".equals(path)) {
                byte[] snapshot = awaitSnapshot(2000);
                if (snapshot == null) {
                    send(exchange, 503, PanelSnapshots.json(error("warming_up")),
                            "application/json; charset=utf-8", false);
                } else {
                    send(exchange, 200, snapshot, "application/json; charset=utf-8", false);
                }
                return;
            }
            if ("/api/events".equals(path)) {
                streaming = true;
                stream(exchange);
                return;
            }
            if (path.startsWith("/api/")) {
                send(exchange, 404, PanelSnapshots.json(error("not_found")),
                        "application/json; charset=utf-8", false);
                return;
            }
            Asset asset = assets.get(path);
            if (asset == null) {
                send(exchange, 404, PanelSnapshots.json(error("not_found")),
                        "application/json; charset=utf-8", false);
                return;
            }
            serveAsset(exchange, asset);
        } catch (IOException | RuntimeException error) {
            try {
                send(exchange, 500, PanelSnapshots.json(error("internal")),
                        "application/json; charset=utf-8", false);
            } catch (IOException ignored) {
                // 客户端已断开
            }
        } finally {
            if (!streaming) exchange.close();
        }
    }

    private boolean authorized(HttpExchange exchange) {
        if (token == null) return true;
        String supplied = exchange.getRequestHeaders().getFirst("X-Panel-Token");
        if (supplied == null) {
            String authorization = exchange.getRequestHeaders().getFirst("Authorization");
            if (authorization != null && authorization.regionMatches(true, 0, "Bearer ", 0, 7)) {
                supplied = authorization.substring(7).trim();
            }
        }
        if (supplied == null) supplied = queryToken(exchange.getRequestURI().getRawQuery());
        if (supplied == null) supplied = cookieToken(exchange.getRequestHeaders().getFirst("Cookie"));
        return supplied != null
                && MessageDigest.isEqual(token, supplied.getBytes(StandardCharsets.UTF_8));
    }

    private static String cookieToken(byte[] token) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(token);
    }

    private static String cookieToken(String cookieHeader) {
        if (cookieHeader == null) return null;
        for (String part : cookieHeader.split(";")) {
            String item = part.trim();
            if (!item.startsWith("panel_token=")) continue;
            try {
                return new String(Base64.getUrlDecoder().decode(item.substring("panel_token=".length())),
                        StandardCharsets.UTF_8);
            } catch (IllegalArgumentException error) {
                return null;
            }
        }
        return null;
    }

    private static String queryToken(String query) {
        if (query == null) return null;
        for (String pair : query.split("&")) {
            int split = pair.indexOf('=');
            String key = split < 0 ? pair : pair.substring(0, split);
            if (!"token".equals(key)) continue;
            String value = split < 0 ? "" : pair.substring(split + 1);
            try {
                return URLDecoder.decode(value, StandardCharsets.UTF_8);
            } catch (IllegalArgumentException error) {
                return null;
            }
        }
        return null;
    }

    private void serveAsset(HttpExchange exchange, Asset asset) throws IOException {
        String ifNoneMatch = exchange.getRequestHeaders().getFirst("If-None-Match");
        if (asset.etag.equals(ifNoneMatch)) {
            exchange.getResponseHeaders().set("ETag", asset.etag);
            exchange.sendResponseHeaders(304, -1);
            return;
        }
        exchange.getResponseHeaders().set("ETag", asset.etag);
        exchange.getResponseHeaders().set("Cache-Control", "public, max-age=86400");
        byte[] body = gzipIfAccepted(exchange, asset.body);
        Headers headers = exchange.getResponseHeaders();
        headers.set("Content-Type", asset.type);
        security(headers);
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(body);
        }
    }

    private void send(HttpExchange exchange, int status, byte[] body, String type, boolean cache)
            throws IOException {
        Headers headers = exchange.getResponseHeaders();
        headers.set("Content-Type", type);
        headers.set("Cache-Control", cache ? "public, max-age=86400" : "no-store");
        if (!cache) headers.set("Pragma", "no-cache");
        security(headers);
        byte[] output = gzipIfAccepted(exchange, body);
        exchange.sendResponseHeaders(status, output.length);
        try (OutputStream stream = exchange.getResponseBody()) {
            stream.write(output);
        }
    }

    private static void security(Headers headers) {
        headers.set("X-Content-Type-Options", "nosniff");
        headers.set("X-Frame-Options", "DENY");
        headers.set("Referrer-Policy", "no-referrer");
        headers.set("Content-Security-Policy", CSP);
    }

    private static byte[] gzipIfAccepted(HttpExchange exchange, byte[] body) throws IOException {
        String accept = exchange.getRequestHeaders().getFirst("Accept-Encoding");
        if (body.length < GZIP_THRESHOLD || accept == null
                || !accept.toLowerCase(Locale.ROOT).contains("gzip")) {
            return body;
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(body.length / 2);
        try (GZIPOutputStream gzip = new GZIPOutputStream(buffer)) {
            gzip.write(body);
        }
        exchange.getResponseHeaders().set("Content-Encoding", "gzip");
        exchange.getResponseHeaders().set("Vary", "Accept-Encoding");
        return buffer.toByteArray();
    }

    private static Map<String, Object> error(String code) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("error", code);
        return error;
    }

    private void sample() {
        if (!sampling.compareAndSet(false, true)) return;
        try {
            CompletionStage<Map<String, Object>> stage = source.snapshot();
            stage.toCompletableFuture().orTimeout(2, TimeUnit.SECONDS).whenComplete((snapshot, error) -> {
                try {
                    if (error == null && snapshot != null) publish(PanelSnapshots.json(snapshot));
                } finally {
                    sampling.set(false);
                }
            });
        } catch (RuntimeException error) {
            sampling.set(false);
        }
    }

    private void publish(byte[] snapshot) {
        synchronized (monitor) {
            latest = snapshot;
            publishedAt = System.currentTimeMillis();
            revision = sequence.incrementAndGet();
            monitor.notifyAll();
        }
    }

    private byte[] awaitSnapshot(long timeoutMillis) {
        byte[] current = latest;
        long seen = revision;
        if (current != null && System.currentTimeMillis() - publishedAt < refreshMillis) {
            return current;
        }
        sample();
        long deadline = System.currentTimeMillis() + timeoutMillis;
        synchronized (monitor) {
            while (revision == seen) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) return latest;
                try {
                    monitor.wait(remaining);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    return latest;
                }
            }
            return latest;
        }
    }

    private void stream(HttpExchange exchange) throws IOException {
        if (sseClients.incrementAndGet() > MAX_SSE) {
            sseClients.decrementAndGet();
            send(exchange, 503, PanelSnapshots.json(error("too_many_streams")),
                    "application/json; charset=utf-8", false);
            exchange.close();
            return;
        }
        try {
            Headers headers = exchange.getResponseHeaders();
            headers.set("Content-Type", "text/event-stream; charset=utf-8");
            headers.set("Cache-Control", "no-store");
            headers.set("Connection", "keep-alive");
            headers.set("X-Accel-Buffering", "no");
            security(headers);
            exchange.sendResponseHeaders(200, 0);
            OutputStream output = exchange.getResponseBody();
            Map<String, Object> hello = new LinkedHashMap<>();
            hello.put("role", source.role());
            hello.put("refreshMillis", refreshMillis);
            hello.put("revision", revision);
            writeEvent(output, "hello", PanelSnapshots.json(hello), revision);
            long seen = -1;
            while (running) {
                byte[] snapshot;
                long current;
                synchronized (monitor) {
                    while (running && revision == seen) {
                        try {
                            monitor.wait(Math.max(1000, refreshMillis * 2L));
                        } catch (InterruptedException error) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                    if (!running) return;
                    snapshot = latest;
                    current = revision;
                    seen = current;
                }
                if (snapshot != null) writeEvent(output, "snapshot", snapshot, current);
            }
        } finally {
            sseClients.decrementAndGet();
            exchange.close();
        }
    }

    private static void writeEvent(OutputStream output, String event, byte[] data, long id) throws IOException {
        output.write(("event: " + event + "\nid: " + id + "\ndata: ").getBytes(StandardCharsets.UTF_8));
        output.write(data);
        output.write("\n\n".getBytes(StandardCharsets.UTF_8));
        output.flush();
    }

    @Override
    public void close() {
        running = false;
        synchronized (monitor) {
            monitor.notifyAll();
        }
        publisher.shutdownNow();
        server.stop(0);
        http.shutdownNow();
    }
}
