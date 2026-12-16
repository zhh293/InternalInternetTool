package tunnel.quic.launcher;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import tunnel.quic.panel.PanelSnapshots;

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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPOutputStream;

/**
 * 本地启动面板：提供前端页面、配置校验/保存、一键启动/停止本地客户端或服务端、
 * 导入公钥/身份/凭据文件与查看运行日志。仅面向本机使用，默认只监听回环地址。
 */
public final class LauncherServer implements AutoCloseable {
    private static final int GZIP_THRESHOLD = 512;
    private static final int MAX_BODY = 256 * 1024;
    private static final ObjectMapper JSON = new ObjectMapper();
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
    private final LauncherService service;
    private final byte[] token;
    private final long startedAt;
    private final Map<String, Asset> assets;
    private final ExecutorService http;
    private volatile boolean running = true;

    private LauncherServer(LauncherConfig config, LauncherService service) throws IOException {
        this.service = service;
        this.token = config.token == null ? null : config.token.getBytes(StandardCharsets.UTF_8);
        this.startedAt = System.currentTimeMillis();
        this.assets = loadAssets();
        this.http = new ThreadPoolExecutor(2, 24, 60, TimeUnit.SECONDS,
                new java.util.concurrent.SynchronousQueue<>(), daemon("launcher-http"),
                new ThreadPoolExecutor.AbortPolicy());
        this.server = HttpServer.create(config.listen, 0);
        this.server.setExecutor(http);
        this.server.createContext("/", this::handle);
    }

    public static LauncherServer start(LauncherConfig config, LauncherService service) throws IOException {
        LauncherServer launcher = new LauncherServer(config, service);
        launcher.server.start();
        String healthRole = service.role() == LauncherConfig.Role.CLIENT ? "launcher" : "server-launcher";
        System.out.println("launcher=LISTENING role=" + healthRole + " listen="
                + PanelSnapshots.address(launcher.address()));
        return launcher;
    }

    public InetSocketAddress address() {
        return server.getAddress();
    }

    private static Map<String, Asset> loadAssets() throws IOException {
        Map<String, Asset> assets = new LinkedHashMap<>();
        assets.put("/", asset("/launcher/index.html", "text/html; charset=utf-8"));
        assets.put("/app.js", asset("/launcher/app.js", "text/javascript; charset=utf-8"));
        assets.put("/style.css", asset("/launcher/style.css", "text/css; charset=utf-8"));
        assets.put("/favicon.svg", asset("/panel/favicon.svg", "image/svg+xml"));
        return assets;
    }

    private static Asset asset(String resource, String type) throws IOException {
        try (InputStream input = LauncherServer.class.getResourceAsStream(resource)) {
            if (input == null) throw new IllegalStateException("missing resource " + resource);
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
        try {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            if (!"GET".equals(method) && !"POST".equals(method)) {
                exchange.getResponseHeaders().set("Allow", "GET, POST");
                send(exchange, 405, PanelSnapshots.json(error("method_not_allowed")),
                        "application/json; charset=utf-8", false);
                return;
            }
            if (!authorized(exchange)) {
                send(exchange, 401, PanelSnapshots.json(error("unauthorized")),
                        "application/json; charset=utf-8", false);
                return;
            }
            if ("POST".equals(method) && !sameOrigin(exchange)) {
                send(exchange, 403, PanelSnapshots.json(error("cross_origin_denied")),
                        "application/json; charset=utf-8", false);
                return;
            }
            if ("GET".equals(method) && token != null && "/".equals(path)) {
                exchange.getResponseHeaders().set("Set-Cookie",
                        "launcher_token=" + cookieToken(token) + "; Path=/; HttpOnly; SameSite=Strict");
            }
            if ("POST".equals(method)) {
                handlePost(exchange, path);
                return;
            }
            if ("/api/health".equals(path)) {
                Map<String, Object> health = new LinkedHashMap<>();
                health.put("status", "ok");
                health.put("role", service.role() == LauncherConfig.Role.CLIENT ? "launcher" : "server-launcher");
                health.put("uptimeMillis", Math.max(0, System.currentTimeMillis() - startedAt));
                send(exchange, 200, PanelSnapshots.json(health), "application/json; charset=utf-8", false);
                return;
            }
            if ("/api/schema".equals(path)) {
                send(exchange, 200, PanelSnapshots.json(service.schema()),
                        "application/json; charset=utf-8", false);
                return;
            }
            if ("/api/config".equals(path)) {
                send(exchange, 200, PanelSnapshots.json(service.currentConfig()),
                        "application/json; charset=utf-8", false);
                return;
            }
            if ("/api/status".equals(path)) {
                send(exchange, 200, PanelSnapshots.json(service.status()),
                        "application/json; charset=utf-8", false);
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
            exchange.close();
        }
    }

    private void handlePost(HttpExchange exchange, String path) throws IOException {
        try {
            switch (path) {
                case "/api/save": {
                    Map<String, Object> form = readJson(exchange);
                    send(exchange, 200, PanelSnapshots.json(service.save(form)),
                            "application/json; charset=utf-8", false);
                    return;
                }
                case "/api/start": {
                    Map<String, Object> form = readJson(exchange);
                    send(exchange, 200, PanelSnapshots.json(service.start(form)),
                            "application/json; charset=utf-8", false);
                    return;
                }
                case "/api/stop": {
                    drainBody(exchange);
                    send(exchange, 200, PanelSnapshots.json(service.stop()),
                            "application/json; charset=utf-8", false);
                    return;
                }
                case "/api/import": {
                    Map<String, Object> body = readJson(exchange);
                    Object kind = body.get("kind");
                    Object content = body.get("content");
                    Object fileName = body.get("fileName");
                    Map<String, Object> result = service.importFile(
                            kind instanceof String ? (String) kind : null,
                            content instanceof String ? (String) content : null,
                            fileName instanceof String ? (String) fileName : null);
                    send(exchange, 200, PanelSnapshots.json(result),
                            "application/json; charset=utf-8", false);
                    return;
                }
                default:
                    send(exchange, 404, PanelSnapshots.json(error("not_found")),
                            "application/json; charset=utf-8", false);
            }
        } catch (LauncherException error) {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("error", error.code);
            body.put("message", error.getMessage());
            body.put("errors", error.errors);
            send(exchange, error.status, PanelSnapshots.json(body),
                    "application/json; charset=utf-8", false);
        }
    }

    private Map<String, Object> readJson(HttpExchange exchange) throws IOException, LauncherException {
        String contentType = exchange.getRequestHeaders().getFirst("Content-Type");
        if (contentType == null || !contentType.toLowerCase(Locale.ROOT).startsWith("application/json")) {
            drainBody(exchange);
            throw new LauncherException(415, "unsupported_media_type", "请求体必须是 application/json");
        }
        byte[] body = readBody(exchange);
        if (body.length == 0) throw new LauncherException(400, "invalid_json", "请求体为空");
        try {
            Map<String, Object> parsed = JSON.readValue(body, new TypeReference<Map<String, Object>>() {
            });
            if (parsed == null) throw new LauncherException(400, "invalid_json", "请求体必须是 JSON 对象");
            return parsed;
        } catch (IOException error) {
            throw new LauncherException(400, "invalid_json", "JSON 解析失败：" + error.getMessage());
        }
    }

    private static void drainBody(HttpExchange exchange) throws IOException {
        byte[] buffer = new byte[4096];
        long total = 0;
        try (InputStream input = exchange.getRequestBody()) {
            int read;
            while ((read = input.read(buffer)) >= 0) {
                total += read;
                if (total > MAX_BODY) break;
            }
        }
    }

    private static byte[] readBody(HttpExchange exchange) throws IOException, LauncherException {
        try (InputStream input = exchange.getRequestBody()) {
            byte[] body = input.readNBytes(MAX_BODY + 1);
            if (body.length > MAX_BODY) {
                throw new LauncherException(413, "too_large", "请求体超过 256 KiB 上限");
            }
            return body;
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

    private static boolean sameOrigin(HttpExchange exchange) {
        String origin = exchange.getRequestHeaders().getFirst("Origin");
        if (origin == null || origin.isBlank()) return true;
        String host = exchange.getRequestHeaders().getFirst("Host");
        if (host == null) return false;
        return origin.equalsIgnoreCase("http://" + host) || origin.equalsIgnoreCase("https://" + host);
    }

    private static String cookieToken(byte[] token) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(token);
    }

    private static String cookieToken(String cookieHeader) {
        if (cookieHeader == null) return null;
        for (String part : cookieHeader.split(";")) {
            String item = part.trim();
            if (!item.startsWith("launcher_token=")) continue;
            try {
                return new String(Base64.getUrlDecoder().decode(item.substring("launcher_token=".length())),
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

    @Override
    public void close() {
        running = false;
        server.stop(0);
        http.shutdownNow();
    }
}
