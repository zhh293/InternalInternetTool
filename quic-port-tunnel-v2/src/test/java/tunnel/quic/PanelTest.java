package tunnel.quic;

import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.core.Metrics;
import tunnel.quic.launcher.ClientConfigDraft;
import tunnel.quic.launcher.LauncherConfig;
import tunnel.quic.launcher.LauncherServer;
import tunnel.quic.launcher.LauncherService;
import tunnel.quic.launcher.OpsService;
import tunnel.quic.launcher.ServerConfigDraft;
import tunnel.quic.panel.PanelServer;
import tunnel.quic.panel.PanelSnapshots;
import tunnel.quic.panel.PanelSource;
import tunnel.quic.panel.ServerPanelSource;
import tunnel.quic.server.binding.BindingRegistry;
import tunnel.quic.server.session.SessionRegistry;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;

/** T10 面板单元验收：配置、HTTP 状态码、ETag/304、gzip、SSE、脱敏。 */
public final class PanelTest {
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();

    public static void main(String[] args) throws Exception {
        configuration();
        accumulators();
        signals();
        http();
        redaction();
        launcher();
        serverLauncher();
        opsLauncher();
        opsAutoSecrets();
        System.out.println("PASS panel config, LongAdder totals, HTTP status codes, ETag/304, gzip, SSE, redaction, "
                + "client launcher, server launcher and ops launcher");
    }

    private static void accumulators() {
        Metrics metrics = new Metrics();
        metrics.add("active.tcp", 1);
        metrics.addTotal("total.bytes", 1024);
        metrics.addTotal("total.bytes", 512);
        metrics.addTotal("total.tcp.bytes", 1536);
        check(metrics.get("total.bytes") == 1536);
        check(metrics.entries().get("total.bytes") == 1536);
        check(metrics.entries().get("total.tcp.bytes") == 1536);
        check(metrics.entries().get("active.tcp") == 1);
        check(metrics.snapshot().contains("total.bytes=1536"));
    }

    private static void configuration() throws Exception {
        Path dir = Files.createTempDirectory("panel-config");
        Files.writeString(dir.resolve("token"), "panel-secret\n");
        Files.writeString(dir.resolve("auth.token"), "auth-secret\n");
        Files.writeString(dir.resolve("public.pem"), "unused");
        Path client = dir.resolve("client.yml");
        Files.writeString(client, "server:\n"
                + "  endpoint: 127.0.0.1:7443\n"
                + "  trustedPublicKeyFile: public.pem\n"
                + "  clientId: office\n"
                + "  credentialFile: auth.token\n"
                + "mappings:\n"
                + "  - id: website\n"
                + "    protocol: tcp\n"
                + "    remotePort: 18080\n"
                + "    localAddress: 127.0.0.1:8080\n"
                + "panel:\n"
                + "  listen: 127.0.0.1:9191\n"
                + "  tokenFile: token\n"
                + "  refreshMillis: 500\n");
        Settings.Client parsed = new Settings.Client(client);
        check(parsed.panel != null);
        check(parsed.panel.listen.getPort() == 9191);
        check("panel-secret".equals(parsed.panel.token));
        check(parsed.panel.refreshMillis == 500);

        Path server = dir.resolve("server.yml");
        Files.writeString(server, "listen: 127.0.0.1:7443\n"
                + "bindAddress: 127.0.0.1\n"
                + "identityFile: identity.p12\n"
                + "clients:\n"
                + "  office:\n"
                + "    credentialFile: auth.token\n"
                + "    protocols: [tcp, udp]\n"
                + "    ports: [18080, 1053-1054]\n"
                + "panel: {}\n");
        Settings.Server defaults = new Settings.Server(server);
        check(defaults.panel != null);
        check(defaults.panel.listen.getPort() == 9090);
        check(defaults.panel.token == null);
        check(defaults.panel.refreshMillis == 1000);

        Files.writeString(server, "listen: 127.0.0.1:7443\n"
                + "bindAddress: 127.0.0.1\n"
                + "identityFile: identity.p12\n"
                + "clients:\n"
                + "  office:\n"
                + "    credentialFile: auth.token\n"
                + "    protocols: [tcp]\n"
                + "    ports: [18080]\n");
        check(new Settings.Server(server).panel == null);

        boolean nonLoopback = false;
        try {
            new Settings.Panel(new InetSocketAddress("0.0.0.0", 9090), null, 1000);
        } catch (IllegalArgumentException error) {
            nonLoopback = true;
        }
        check(nonLoopback);

        boolean refresh = false;
        try {
            new Settings.Panel(new InetSocketAddress("127.0.0.1", 9090), null, 100);
        } catch (IllegalArgumentException error) {
            refresh = true;
        }
        check(refresh);
    }

    private static void signals() {
        Map<String, Long> metrics = new LinkedHashMap<>();
        metrics.put("error.AUTH", 2L);
        metrics.put("udp.drop.session_limit", 5L);
        metrics.put("total.bytes", 99L);
        metrics.put("reconnect", 1L);
        metrics.put("flow.reject.capacity", 0L);
        List<Map<String, Object>> signals = PanelSnapshots.signals(metrics);
        check(signals.size() == 3);
        check("udp.drop.session_limit".equals(signals.get(0).get("key")));
        check("error.AUTH".equals(signals.get(1).get("key")));
        check("reconnect".equals(signals.get(2).get("key")));
    }

    private static void http() throws Exception {
        Settings.Panel config = new Settings.Panel(
                new InetSocketAddress("127.0.0.1", 0), "panel-secret", 250);
        PanelSource source = new PanelSource() {
            private final long started = System.currentTimeMillis() - 5000;

            @Override
            public String role() {
                return "client";
            }

            @Override
            public int refreshMillis() {
                return 250;
            }

            @Override
            public long startedAt() {
                return started;
            }

            @Override
            public java.util.concurrent.CompletionStage<Map<String, Object>> snapshot() {
                Map<String, Long> metrics = new LinkedHashMap<>();
                metrics.put("total.tcp.bytes", 123L);
                metrics.put("error.AUTH", 1L);
                Map<String, Object> snapshot = PanelSnapshots.base("client", "quic", started,
                        250, System.currentTimeMillis(), metrics);
                snapshot.put("client", Map.of("clientId", "office"));
                return CompletableFuture.completedFuture(snapshot);
            }
        };

        try (PanelServer panel = PanelServer.start(config, source)) {
            String base = "http://127.0.0.1:" + panel.address().getPort();

            HttpResponse<byte[]> health = get(base + "/api/health?token=panel-secret");
            check(health.statusCode() == 200);
            check(text(health).contains("\"status\":\"ok\""));
            check(text(health).contains("\"role\":\"client\""));

            HttpResponse<byte[]> snapshot = get(base + "/api/snapshot", "X-Panel-Token", "panel-secret");
            check(snapshot.statusCode() == 200);
            check(text(snapshot).contains("\"total.tcp.bytes\":123"));
            check("no-store".equals(snapshot.headers().firstValue("Cache-Control").orElse("")));
            check("nosniff".equals(snapshot.headers().firstValue("X-Content-Type-Options").orElse("")));

            HttpResponse<byte[]> index = get(base + "/?token=panel-secret");
            check(index.statusCode() == 200);
            check(text(index).contains("<title>Port Tunnel"));
            check(index.headers().firstValue("Content-Type").orElse("").startsWith("text/html"));
            String cookie = index.headers().firstValue("Set-Cookie").orElse("");
            check(cookie.startsWith("panel_token=") && cookie.contains("HttpOnly"));
            String cookiePair = cookie.split(";", 2)[0];
            HttpResponse<byte[]> viaCookie = get(base + "/app.js", "Cookie", cookiePair);
            check(viaCookie.statusCode() == 200);

            HttpResponse<byte[]> script = get(base + "/app.js", "Authorization", "Bearer panel-secret");
            check(script.statusCode() == 200);
            String etag = script.headers().firstValue("ETag").orElse("");
            check(!etag.isEmpty());
            HttpResponse<byte[]> cached = get(base + "/app.js?token=panel-secret", "If-None-Match", etag);
            check(cached.statusCode() == 304);

            HttpResponse<byte[]> gzip = get(base + "/app.js?token=panel-secret",
                    "Accept-Encoding", "gzip");
            check("gzip".equals(gzip.headers().firstValue("Content-Encoding").orElse("")));
            check(text(gzip).contains("PORT TUNNEL"));

            HttpResponse<byte[]> missing = get(base + "/api/missing?token=panel-secret");
            check(missing.statusCode() == 404);
            check(text(missing).contains("not_found"));

            HttpResponse<byte[]> unauthorized = get(base + "/api/snapshot");
            check(unauthorized.statusCode() == 401);

            HttpResponse<byte[]> method = HTTP.send(HttpRequest.newBuilder(URI.create(base + "/api/snapshot?token=panel-secret"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofByteArray());
            check(method.statusCode() == 405);
            check("GET".equals(method.headers().firstValue("Allow").orElse("")));

            CompletableFuture<Integer> streamed = CompletableFuture.supplyAsync(() -> {
                try {
                    HttpRequest request = HttpRequest.newBuilder(
                                    URI.create(base + "/api/events?token=panel-secret"))
                            .header("Accept", "text/event-stream").GET().build();
                    HttpResponse<InputStream> response = HTTP.send(request,
                            HttpResponse.BodyHandlers.ofInputStream());
                    check(response.statusCode() == 200);
                    try (BufferedReader reader = new BufferedReader(
                            new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                        int snapshots = 0;
                        boolean hello = false;
                        for (String line; (line = reader.readLine()) != null; ) {
                            if (line.startsWith("event: hello")) hello = true;
                            if (line.startsWith("event: snapshot")) snapshots++;
                            if (hello && snapshots >= 2) return snapshots;
                        }
                        return snapshots;
                    }
                } catch (Exception error) {
                    throw new RuntimeException(error);
                }
            });
            check(streamed.get(10, TimeUnit.SECONDS) >= 2);
        }
    }

    private static void redaction() throws Exception {
        Path dir = Files.createTempDirectory("panel-redaction");
        String secret = "auth-" + Long.toHexString(System.nanoTime());
        Files.writeString(dir.resolve("auth.token"), secret);
        Path server = dir.resolve("server.yml");
        Files.writeString(server, "listen: 127.0.0.1:7443\n"
                + "bindAddress: 127.0.0.1\n"
                + "identityFile: identity.p12\n"
                + "clients:\n"
                + "  office:\n"
                + "    credentialFile: auth.token\n"
                + "    protocols: [tcp, udp]\n"
                + "    ports: [18080, 1053]\n"
                + "panel:\n"
                + "  listen: 127.0.0.1:9292\n");
        Settings.Server config = new Settings.Server(server);
        try (Runtime runtime = new Runtime(1)) {
            BindingRegistry bindings = new BindingRegistry(config.bindAddress, runtime, config.limits);
            SessionRegistry registry = new SessionRegistry(config.limits.sessionsPerClient);
            ServerPanelSource source = new ServerPanelSource(config, registry, bindings, runtime,
                    System.currentTimeMillis());
            Map<String, Object> snapshot = source.snapshot().toCompletableFuture().get(5, TimeUnit.SECONDS);
            String json = new String(PanelSnapshots.json(snapshot), StandardCharsets.UTF_8);
            check(json.contains("\"role\":\"server\""));
            check(json.contains("18080"));
            check(json.contains("\"protocols\":[\"tcp\",\"udp\"]"));
            check(!json.contains(secret));
            check(!json.contains("auth.token"));
            check(!json.contains("identity.p12"));
        }
    }

    private static void launcher() throws Exception {
        Map<String, Object> schema = ClientConfigDraft.schema();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> fields = (List<Map<String, Object>>) schema.get("fields");
        Map<String, Map<String, Object>> byPath = new LinkedHashMap<>();
        for (Map<String, Object> field : fields) byPath.put((String) field.get("path"), field);
        check(byPath.size() == 33);
        check(Boolean.TRUE.equals(byPath.get("server.endpoint").get("required")));
        check(Boolean.TRUE.equals(byPath.get("server.trustedPublicKeyFile").get("required")));
        check(Boolean.TRUE.equals(byPath.get("server.clientId").get("required")));
        check(Boolean.TRUE.equals(byPath.get("server.credentialFile").get("required")));
        check(Boolean.FALSE.equals(byPath.get("transport").get("required")));
        check(Integer.valueOf(1).equals(byPath.get("server.connections").get("default")));
        check(Integer.valueOf(16777216).equals(byPath.get("limits.tcpBudget").get("default")));
        check(Integer.valueOf(8000).equals(byPath.get("limits.deadMillis").get("default")));
        check("127.0.0.1:9091".equals(byPath.get("panel.listen").get("default")));
        check(Integer.valueOf(10).equals(byPath.get("filters.log").get("default")));
        @SuppressWarnings("unchecked")
        Map<String, Object> defaults = (Map<String, Object>) schema.get("defaults");
        check(Integer.valueOf(128).equals(getPath(defaults, "limits.mappings")));
        check(Boolean.TRUE.equals(getPath(defaults, "limits.datagram")));

        Path dir = Files.createTempDirectory("launcher");
        Files.writeString(dir.resolve("server-public.pem"),
                "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n");
        Files.writeString(dir.resolve("client.token"), "credential-secret\n");

        Map<String, Object> form = validForm();
        ClientConfigDraft.Result result = ClientConfigDraft.validate(form, dir);
        check(result.ok());
        Files.writeString(dir.resolve("client.yml"), ClientConfigDraft.yaml(result.config));
        Settings.Client parsed = new Settings.Client(dir.resolve("client.yml"));
        check(parsed.endpoint.getPort() == 7443);
        check("office".equals(parsed.id));
        check(parsed.connections == 1);
        check(parsed.mappings.containsKey("website"));
        check(parsed.limits.tcpBudget == 16 * 1024 * 1024);
        check(parsed.limits.filters.containsKey("log"));
        check(parsed.panel != null && parsed.panel.listen.getPort() == 9091);

        Map<String, Object> invalid = validForm();
        put(invalid, "server.endpoint", "");
        put(invalid, "panel.listen", "0.0.0.0:9091");
        put(invalid, "panel.tokenFile", "");
        List<Map<String, Object>> mappings = List.of(
                Map.of("id", "dup", "protocol", "tcp", "remotePort", 18080, "localAddress", "127.0.0.1:8080"),
                Map.of("id", "dup", "protocol", "tcp", "remotePort", 18081, "localAddress", "127.0.0.1:8081"));
        invalid.put("mappings", mappings);
        ClientConfigDraft.Result bad = ClientConfigDraft.validate(invalid, dir);
        check(!bad.ok());
        check(hasFieldError(bad.errors, "server.endpoint"));
        check(hasFieldError(bad.errors, "panel.tokenFile"));
        check(hasFieldError(bad.errors, "mappings[1].id"));

        try (LauncherService service = new LauncherService(dir)) {
            check("127.0.0.1:9091".equals(getPath(service.currentConfig(), "panel.listen")));
            Map<String, Object> imported = service.importFile("credential", "token-abc\n");
            check("./client.token".equals(imported.get("path")));
            check("token-abc".equals(Files.readString(dir.resolve("client.token")).strip()));
            Map<String, Object> saved = service.save(form);
            check(Boolean.TRUE.equals(saved.get("ok")));
            check("127.0.0.1:7443".equals(getPath(service.currentConfig(), "server.endpoint")));
            Map<String, Object> status = service.status();
            check(Boolean.FALSE.equals(status.get("running")));
            check("http://127.0.0.1:9091/".equals(status.get("panelUrl")));

            int port = freePort();
            Path tokenFile = dir.resolve("launcher.token");
            Files.writeString(tokenFile, "panel-secret\n");
            Path configFile = dir.resolve("launcher.yml");
            Files.writeString(configFile, "listen: 127.0.0.1:" + port + "\n"
                    + "tokenFile: launcher.token\n"
                    + "workDir: .\n");
            LauncherConfig config = LauncherConfig.load(configFile);
            try (LauncherServer server = LauncherServer.start(config, service)) {
                String base = "http://127.0.0.1:" + server.address().getPort();
                HttpResponse<byte[]> unauthorized = get(base + "/api/health");
                check(unauthorized.statusCode() == 401);
                HttpResponse<byte[]> health = get(base + "/api/health?token=panel-secret");
                check(health.statusCode() == 200);
                check(text(health).contains("\"role\":\"launcher\""));
                HttpResponse<byte[]> index = get(base + "/?token=panel-secret");
                check(index.statusCode() == 200);
                check(text(index).contains("Client Launcher"));
                String cookie = index.headers().firstValue("Set-Cookie").orElse("");
                check(cookie.startsWith("launcher_token=") && cookie.contains("HttpOnly"));
                HttpResponse<byte[]> script = get(base + "/app.js", "Cookie", cookie.split(";", 2)[0]);
                check(script.statusCode() == 200);
                check(text(script).contains("/api/start"));
                HttpResponse<byte[]> schemaResponse = get(base + "/api/schema?token=panel-secret");
                check(schemaResponse.statusCode() == 200);
                check(text(schemaResponse).contains("server.endpoint"));
                String json = new String(PanelSnapshots.json(form), StandardCharsets.UTF_8);
                HttpResponse<byte[]> savedResponse = post(base + "/api/save?token=panel-secret", json);
                check(savedResponse.statusCode() == 200);
                check(text(savedResponse).contains("\"ok\":true"));
                HttpResponse<byte[]> cross = post(base + "/api/save?token=panel-secret", json,
                        "Origin", "http://evil.example");
                check(cross.statusCode() == 403);
                HttpResponse<byte[]> stopped = post(base + "/api/stop?token=panel-secret", "");
                check(stopped.statusCode() == 200);
                check(text(stopped).contains("\"running\":false"));
            }
        }
    }

    private static void serverLauncher() throws Exception {
        Map<String, Object> schema = ServerConfigDraft.schema();
        check("server".equals(schema.get("role")));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> fields = (List<Map<String, Object>>) schema.get("fields");
        Map<String, Map<String, Object>> byPath = new LinkedHashMap<>();
        for (Map<String, Object> field : fields) byPath.put((String) field.get("path"), field);
        check(byPath.containsKey("transport") && byPath.containsKey("identityFile"));
        check(byPath.containsKey("panel.enabled") && byPath.containsKey("panel.tokenFile"));
        check(Boolean.TRUE.equals(byPath.get("listen").get("required")));
        check(Integer.valueOf(16777216).equals(byPath.get("limits.tcpBudget").get("default")));
        @SuppressWarnings("unchecked")
        Map<String, Object> clientsSchema = (Map<String, Object>) schema.get("clients");
        check(Integer.valueOf(1).equals(clientsSchema.get("min")));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> clientFields = (List<Map<String, Object>>) clientsSchema.get("fields");
        check(clientFields.size() == 4);

        Path dir = Files.createTempDirectory("server-launcher");
        generateIdentity(dir.resolve("identity.p12"));
        Files.writeString(dir.resolve("client.token"), "credential-secret\n");
        Files.writeString(dir.resolve("panel.token"), "panel-secret\n");

        Map<String, Object> form = validServerForm();
        ServerConfigDraft.Result result = ServerConfigDraft.validate(form, dir);
        check(result.ok());
        Path yml = dir.resolve("server.yml");
        Files.writeString(yml, ServerConfigDraft.yaml(result.config));
        Settings.Server parsed = new Settings.Server(yml);
        check(parsed.endpoint.getPort() == 17443);
        check("tcp".equals(parsed.transport.name().toLowerCase()));
        check(parsed.permissions.containsKey("office"));
        check(parsed.permissions.get("office").protocols().equals(List.of("tcp")));
        check(parsed.permissions.get("office").ports().equals(List.of("7777", "18080-18081")));
        check(parsed.limits.sessionsPerClient == 1);
        check(parsed.panel != null && parsed.panel.listen.getPort() == 19090);

        Map<String, Object> disabled = validServerForm();
        put(disabled, "panel.enabled", false);
        ServerConfigDraft.Result noPanel = ServerConfigDraft.validate(disabled, dir);
        check(noPanel.ok());
        check(!noPanel.config.containsKey("panel"));

        Map<String, Object> invalid = ServerConfigDraft.defaults();
        put(invalid, "listen", "");
        put(invalid, "identityFile", "./missing.p12");
        put(invalid, "panel.listen", "0.0.0.0:19090");
        put(invalid, "panel.tokenFile", "");
        invalid.put("clients", List.of(
                Map.of("name", "bad id", "credentialFile", "./missing.token", "protocols", "icmp", "ports", "70000"),
                Map.of("name", "dup", "credentialFile", "./client.token", "protocols", "tcp", "ports", "7777"),
                Map.of("name", "dup", "credentialFile", "./client.token", "protocols", "tcp", "ports", "7778")));
        ServerConfigDraft.Result bad = ServerConfigDraft.validate(invalid, dir);
        check(!bad.ok());
        check(hasFieldError(bad.errors, "listen"));
        check(hasFieldError(bad.errors, "identityFile"));
        check(hasFieldError(bad.errors, "panel.tokenFile"));
        check(hasFieldError(bad.errors, "clients[0].name"));
        check(hasFieldError(bad.errors, "clients[0].credentialFile"));
        check(hasFieldError(bad.errors, "clients[0].protocols"));
        check(hasFieldError(bad.errors, "clients[0].ports"));
        check(hasFieldError(bad.errors, "clients[2].name"));

        try (LauncherService service = new LauncherService(dir, LauncherConfig.Role.SERVER)) {
            check("server".equals(service.schema().get("role")));
            Map<String, Object> importedIdentity = service.importFile("identity",
                    Base64.getEncoder().encodeToString(Files.readAllBytes(dir.resolve("identity.p12"))));
            check("./identity.p12".equals(importedIdentity.get("path")));
            Map<String, Object> importedCredential = service.importFile("credential", "token-server\n");
            check("./client.token".equals(importedCredential.get("path")));
            Map<String, Object> namedCredential = service.importFile("credential", "token-zhh\n", "zhh");
            check("./zhh.token".equals(namedCredential.get("path")));
            check("token-zhh".equals(Files.readString(dir.resolve("zhh.token")).strip()));
            Map<String, Object> importedToken = service.importFile("panelToken", "panel-token\n");
            check("./panel.token".equals(importedToken.get("path")));
            boolean rejected = false;
            try {
                service.importFile("identity", Base64.getEncoder().encodeToString("not-pkcs12".getBytes(StandardCharsets.UTF_8)));
            } catch (Exception error) {
                rejected = true;
            }
            check(rejected);
            Map<String, Object> saved = service.save(form);
            check(Boolean.TRUE.equals(saved.get("ok")));
            check(String.valueOf(saved.get("configPath")).endsWith("server.yml"));
            check("tcp".equals(getPath(service.currentConfig(), "transport")));
            Map<String, Object> status = service.status();
            check("server".equals(status.get("role")));
            check(Boolean.FALSE.equals(status.get("running")));
            check("http://127.0.0.1:19090/".equals(status.get("panelUrl")));

            int port = freePort();
            Path configFile = dir.resolve("launcher-server.yml");
            Files.writeString(configFile, "listen: 127.0.0.1:" + port + "\n"
                    + "tokenFile: panel.token\n"
                    + "workDir: .\n");
            LauncherConfig config = LauncherConfig.load(configFile, LauncherConfig.Role.SERVER);
            try (LauncherServer server = LauncherServer.start(config, service)) {
                String base = "http://127.0.0.1:" + server.address().getPort();
                check(get(base + "/api/health").statusCode() == 401);
                HttpResponse<byte[]> health = get(base + "/api/health?token=panel-token");
                check(health.statusCode() == 200);
                check(text(health).contains("\"role\":\"server-launcher\""));
                HttpResponse<byte[]> index = get(base + "/?token=panel-token");
                check(index.statusCode() == 200);
                check(text(index).contains("Client Launcher"));
                HttpResponse<byte[]> script = get(base + "/app.js?token=panel-token");
                check(text(script).contains("buildClientsSection"));
                HttpResponse<byte[]> schemaResponse = get(base + "/api/schema?token=panel-token");
                check(text(schemaResponse).contains("\"role\":\"server\""));
                check(text(schemaResponse).contains("\"clients\""));
                String json = new String(PanelSnapshots.json(form), StandardCharsets.UTF_8);
                HttpResponse<byte[]> savedResponse = post(base + "/api/save?token=panel-token", json);
                check(savedResponse.statusCode() == 200);
                check(text(savedResponse).contains("\"ok\":true"));
                HttpResponse<byte[]> cross = post(base + "/api/save?token=panel-token", json,
                        "Origin", "http://evil.example");
                check(cross.statusCode() == 403);
                HttpResponse<byte[]> stopped = post(base + "/api/stop?token=panel-token", "");
                check(stopped.statusCode() == 200);
                check(text(stopped).contains("\"running\":false"));
            }

            int listenPort = freePort();
            int observatoryPort = freePort();
            Map<String, Object> runForm = validServerForm();
            put(runForm, "listen", "127.0.0.1:" + listenPort);
            put(runForm, "bindAddress", "127.0.0.1");
            put(runForm, "panel.listen", "127.0.0.1:" + observatoryPort);
            try {
                Map<String, Object> started = service.start(runForm);
                check(Boolean.TRUE.equals(started.get("running")));
                Map<String, Object> live = started;
                long deadline = System.currentTimeMillis() + 20000;
                while (System.currentTimeMillis() < deadline) {
                    live = service.status();
                    if ("LISTENING".equals(live.get("state")) || !Boolean.TRUE.equals(live.get("running"))) break;
                    Thread.sleep(100);
                }
                check(Boolean.TRUE.equals(live.get("running")));
                check("LISTENING".equals(live.get("state")));
                check(String.valueOf(live.get("panelUrl")).contains(":" + observatoryPort + "/"));
                Map<String, Object> stoppedRun = service.stop();
                check(Boolean.FALSE.equals(stoppedRun.get("running")));
            } finally {
                service.stop();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void opsLauncher() throws Exception {
        Path dir = Files.createTempDirectory("ops-launcher");
        generateIdentity(dir.resolve("identity.p12"));
        Files.writeString(dir.resolve("client.token"), "credential-secret\n");
        Map<String, Object> schema = new OpsService(dir).schema();
        check("ops".equals(schema.get("role")));
        List<Map<String, Object>> fields = (List<Map<String, Object>>) schema.get("fields");
        Map<String, Map<String, Object>> byPath = new LinkedHashMap<>();
        for (Map<String, Object> field : fields) byPath.put((String) field.get("path"), field);
        check(byPath.containsKey("ssh.host") && byPath.containsKey("ssh.identityFile"));
        check(byPath.containsKey("client.transport") && byPath.containsKey("client.server.endpoint"));
        check(byPath.containsKey("server.transport") && byPath.containsKey("server.identityFile"));
        check(!byPath.containsKey("panel.enabled") && !byPath.containsKey("client.panel.listen"));
        check(!byPath.containsKey("client.server.trustedPublicKeyFile"));
        List<Map<String, Object>> groups = (List<Map<String, Object>>) schema.get("groups");
        for (Map<String, Object> group : groups) {
            check(!"panel".equals(group.get("id")));
        }
        Map<String, Object> defaults = (Map<String, Object>) schema.get("defaults");
        check("".equals(getPath(defaults, "ssh.host")));
        check("/root/tunnel".equals(getPath(defaults, "ssh.remoteDir")));
        check(!((Map<String, Object>) getPath(defaults, "client")).containsKey("panel"));
        check(!((Map<String, Object>) getPath(defaults, "server")).containsKey("panel"));

        try (OpsService service = new OpsService(dir)) {
            Map<String, Object> importedIdentity = service.importFile("identity",
                    Base64.getEncoder().encodeToString(Files.readAllBytes(dir.resolve("identity.p12"))));
            check("./identity.p12".equals(importedIdentity.get("path")));
            check(Files.isRegularFile(dir.resolve("server-public.pem")));
            Map<String, Object> importedCredential = service.importFile("credential", "credential-secret\n");
            check("./client.token".equals(importedCredential.get("path")));
            Map<String, Object> importedKey = service.importFile("sshKey",
                    "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n");
            check("./ssh-key.pem".equals(importedKey.get("path")));

            Map<String, Object> form = validOpsForm();
            Map<String, Object> saved = service.save(form);
            check(Boolean.TRUE.equals(saved.get("ok")));
            check(String.valueOf(saved.get("configPath")).contains("client.yml"));
            check(Files.isRegularFile(dir.resolve("client.yml")));
            check(Files.isRegularFile(dir.resolve("server.yml")));
            Settings.Client client = new Settings.Client(dir.resolve("client.yml"));
            Settings.Server server = new Settings.Server(dir.resolve("server.yml"));
            check(client.panel == null);
            check(server.panel == null);
            check(client.endpoint.getPort() == 17443);
            check("office".equals(client.id));
            check(server.permissions.containsKey("office"));
            check(Files.readString(dir.resolve("client.yml")).contains("./server-public.pem"));
            check(!Files.readString(dir.resolve("server.yml")).contains("panel:"));

            Map<String, Object> bad = validOpsForm();
            put(bad, "ssh.remoteDir", "/root/../bad");
            put(bad, "server.transport", "quic");
            put(bad, "server.clients", List.of(Map.of(
                    "name", "office", "credentialFile", "./client.token",
                    "protocols", "tcp", "ports", "7777")));
            boolean rejected = false;
            try {
                service.save(bad);
            } catch (tunnel.quic.launcher.LauncherException error) {
                rejected = true;
                check(hasFieldError(error.errors, "ssh.remoteDir"));
                check(hasFieldError(error.errors, "server.transport"));
                check(hasFieldError(error.errors, "client.mappings[0].remotePort"));
            }
            check(rejected);
            Map<String, Object> status = service.status();
            check("ops".equals(status.get("role")));
            check(Boolean.FALSE.equals(status.get("running")));

            int port = freePort();
            Path configFile = dir.resolve("ops.yml");
            Files.writeString(configFile, "listen: 127.0.0.1:" + port + "\n"
                    + "workDir: .\n");
            LauncherConfig config = LauncherConfig.load(configFile, LauncherConfig.Role.OPS);
            try (LauncherServer http = LauncherServer.start(config, service)) {
                String base = "http://127.0.0.1:" + http.address().getPort();
                HttpResponse<byte[]> health = get(base + "/api/health");
                check(health.statusCode() == 200);
                check(text(health).contains("\"role\":\"ops-launcher\""));
                HttpResponse<byte[]> index = get(base + "/");
                check(index.statusCode() == 200);
                check(text(index).contains("Client Launcher"));
                HttpResponse<byte[]> schemaResponse = get(base + "/api/schema");
                check(schemaResponse.statusCode() == 200);
                String schemaText = text(schemaResponse);
                check(schemaText.contains("\"role\":\"ops\""));
                check(schemaText.contains("ssh.identityFile"));
                check(schemaText.contains("client.transport"));
                check(schemaText.contains("server-clients"));
                check(!schemaText.contains("panel.enabled"));
                HttpResponse<byte[]> script = get(base + "/app.js");
                check(text(script).contains("One-Click Ops"));
                String json = new String(PanelSnapshots.json(form), StandardCharsets.UTF_8);
                HttpResponse<byte[]> stopped = post(base + "/api/stop", "");
                check(stopped.statusCode() == 200);
                check(text(stopped).contains("\"running\":false"));
                HttpResponse<byte[]> savedResponse = post(base + "/api/save", json);
                check(savedResponse.statusCode() == 200);
                check(text(savedResponse).contains("\"ok\":true"));
                HttpResponse<byte[]> cross = post(base + "/api/save", json,
                        "Origin", "http://evil.example");
                check(cross.statusCode() == 403);
            }
        }
    }

    private static Map<String, Object> validOpsForm() {
        Map<String, Object> form = new LinkedHashMap<>();
        Map<String, Object> ssh = new LinkedHashMap<>();
        ssh.put("host", "127.0.0.1");
        ssh.put("port", 22);
        ssh.put("user", "root");
        ssh.put("identityFile", "./ssh-key.pem");
        ssh.put("remoteDir", "/root/tunnel");
        ssh.put("javaOptions", "-Xmx128m");
        form.put("ssh", ssh);
        Map<String, Object> client = ClientConfigDraft.defaults();
        put(client, "transport", "tcp");
        put(client, "server.endpoint", "127.0.0.1:17443");
        put(client, "server.clientId", "office");
        put(client, "server.credentialFile", "./client.token");
        put(client, "server.connections", 1);
        client.put("mappings", List.of(Map.of(
                "id", "website", "protocol", "tcp", "remotePort", 18080, "localAddress", "127.0.0.1:8080")));
        form.put("client", client);
        Map<String, Object> server = ServerConfigDraft.defaults();
        put(server, "transport", "tcp");
        put(server, "listen", "0.0.0.0:17443");
        put(server, "bindAddress", "0.0.0.0");
        put(server, "identityFile", "./identity.p12");
        put(server, "limits.sessionsPerClient", 1);
        server.put("clients", List.of(Map.of(
                "name", "office", "credentialFile", "./client.token",
                "protocols", "tcp", "ports", "7777, 18080-18081")));
        form.put("server", server);
        return form;
    }

    private static Map<String, Object> validServerForm() {
        Map<String, Object> form = ServerConfigDraft.defaults();
        put(form, "transport", "tcp");
        put(form, "listen", "0.0.0.0:17443");
        put(form, "identityFile", "./identity.p12");
        put(form, "limits.sessionsPerClient", 1);
        put(form, "filters.log", 10);
        put(form, "panel.listen", "127.0.0.1:19090");
        put(form, "panel.tokenFile", "./panel.token");
        form.put("clients", List.of(Map.of(
                "name", "office",
                "credentialFile", "./client.token",
                "protocols", "tcp",
                "ports", "7777, 18080-18081")));
        return form;
    }

    @SuppressWarnings("unchecked")
    private static void opsAutoSecrets() throws Exception {
        Path dir = Files.createTempDirectory("ops-auto");
        Files.writeString(dir.resolve("ssh-key.pem"),
                "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n");
        Map<String, Object> form = validOpsForm();
        put(form, "ssh.port", 1);
        put(form, "server.clients", List.of(Map.of(
                "name", "office", "credentialFile", "./office.token",
                "protocols", "tcp", "ports", "7777, 18080-18081")));
        try (OpsService service = new OpsService(dir)) {
            Map<String, Object> saved = service.save(form);
            check(Boolean.TRUE.equals(saved.get("ok")));
            check(Files.size(dir.resolve("identity.p12")) > 0);
            check(Files.isRegularFile(dir.resolve("server-public.pem")));
            String clientToken = Files.readString(dir.resolve("client.token"), StandardCharsets.UTF_8).strip();
            String serverToken = Files.readString(dir.resolve("office.token"), StandardCharsets.UTF_8).strip();
            check(!clientToken.isEmpty());
            check(clientToken.equals(serverToken));
            Settings.Client client = new Settings.Client(dir.resolve("client.yml"));
            Settings.Server server = new Settings.Server(dir.resolve("server.yml"));
            check(client.panel == null && server.panel == null);
            check(server.permissions.containsKey("office"));
        }
    }

    private static void generateIdentity(Path target) throws Exception {
        Path keytool = Path.of(System.getProperty("java.home"), "bin",
                System.getProperty("os.name", "").toLowerCase().contains("win") ? "keytool.exe" : "keytool");
        Path temporary = target.resolveSibling("keytool-tmp.p12");
        Process process = new ProcessBuilder(keytool.toString(),
                "-genkeypair", "-alias", "tunnel", "-keyalg", "EC", "-groupname", "secp256r1",
                "-dname", "CN=tunnel-test", "-storetype", "PKCS12",
                "-keystore", temporary.toString(), "-storepass", "changeit", "-keypass", "changeit",
                "-noprompt").redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!process.waitFor(30, TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new AssertionError("keytool failed: " + output);
        }
        java.security.KeyStore input = java.security.KeyStore.getInstance("PKCS12");
        try (InputStream stream = Files.newInputStream(temporary)) {
            input.load(stream, "changeit".toCharArray());
        }
        java.security.Key key = input.getKey("tunnel", "changeit".toCharArray());
        java.security.cert.Certificate[] chain = input.getCertificateChain("tunnel");
        java.security.KeyStore outputStore = java.security.KeyStore.getInstance("PKCS12");
        outputStore.load(null, null);
        outputStore.setKeyEntry("tunnel", key, new char[0], chain);
        try (java.io.OutputStream stream = Files.newOutputStream(target)) {
            outputStore.store(stream, new char[0]);
        }
        Files.deleteIfExists(temporary);
    }

    private static Map<String, Object> validForm() {
        Map<String, Object> form = ClientConfigDraft.defaults();
        put(form, "server.endpoint", "127.0.0.1:7443");
        put(form, "server.clientId", "office");
        form.put("mappings", List.of(Map.of(
                "id", "website", "protocol", "tcp", "remotePort", 18080, "localAddress", "127.0.0.1:8080")));
        return form;
    }

    @SuppressWarnings("unchecked")
    private static void put(Map<String, Object> root, String path, Object value) {
        String[] parts = path.split("\\.");
        Map<String, Object> current = root;
        for (int i = 0; i < parts.length - 1; i++) {
            Object next = current.get(parts[i]);
            if (!(next instanceof Map)) {
                next = new LinkedHashMap<String, Object>();
                current.put(parts[i], next);
            }
            current = (Map<String, Object>) next;
        }
        current.put(parts[parts.length - 1], value);
    }

    private static Object getPath(Map<String, Object> root, String path) {
        Object current = root;
        for (String part : path.split("\\.")) {
            if (!(current instanceof Map)) return null;
            current = ((Map<?, ?>) current).get(part);
        }
        return current;
    }

    private static boolean hasFieldError(List<Map<String, String>> errors, String field) {
        for (Map<String, String> error : errors) {
            if (field.equals(error.get("field"))) return true;
        }
        return false;
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static HttpResponse<byte[]> post(String url, String body, String... headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        for (int i = 0; i + 1 < headers.length; i += 2) request.header(headers[i], headers[i + 1]);
        return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static HttpResponse<byte[]> get(String url, String... headers) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(10)).GET();
        for (int i = 0; i + 1 < headers.length; i += 2) request.header(headers[i], headers[i + 1]);
        return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static String text(HttpResponse<byte[]> response) throws Exception {
        byte[] body = response.body();
        if ("gzip".equals(response.headers().firstValue("Content-Encoding").orElse(""))) {
            try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(body))) {
                body = gzip.readAllBytes();
            }
        }
        return new String(body, StandardCharsets.UTF_8);
    }

    private static void check(boolean condition) {
        if (!condition) throw new AssertionError("panel check failed");
    }
}
