package tunnel.quic.launcher;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.quic.Tls;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 本地启动器：保存表单草稿、校验并生成 client.yml/server.yml、启动/停止对应子进程、
 * 收集日志与运行状态。客户端与服务端共用同一套面板服务逻辑。
 */
public final class LauncherService implements LauncherBackend {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_LOG_LINES = 400;
    private static final int MAX_IMPORT_BYTES = 192 * 1024;
    private static final int MAX_IDENTITY_BYTES = 128 * 1024;
    private static final Pattern STATE_LINE = Pattern.compile("\\b(?:state|server)=([A-Z_]+)");

    private final LauncherConfig.Role role;
    private final Path workDir;
    private final Path statePath;
    private final Path configPath;
    private final Path logPath;
    private final Deque<String> logLines = new ArrayDeque<>();
    private Map<String, Object> savedState;
    private Process process;
    private long startedAt;
    private Long exitCode;
    private volatile String panelUrl;

    public LauncherService(Path workDir) throws IOException {
        this(workDir, LauncherConfig.Role.CLIENT);
    }

    public LauncherService(Path workDir, LauncherConfig.Role role) throws IOException {
        this.role = role == null ? LauncherConfig.Role.CLIENT : role;
        this.workDir = workDir.toAbsolutePath().normalize();
        Files.createDirectories(this.workDir);
        this.statePath = this.workDir.resolve(this.role == LauncherConfig.Role.CLIENT
                ? "launcher.config.json" : "server-launcher.config.json");
        this.configPath = this.workDir.resolve(this.role == LauncherConfig.Role.CLIENT ? "client.yml" : "server.yml");
        this.logPath = this.workDir.resolve(this.role == LauncherConfig.Role.CLIENT ? "client.log" : "server.log");
        this.savedState = readSavedState();
        this.panelUrl = panelUrlFrom(savedState);
    }

    public Path workDir() {
        return workDir;
    }

    public LauncherConfig.Role role() {
        return role;
    }

    @Override
    public String healthRole() {
        return role == LauncherConfig.Role.CLIENT ? "launcher" : "server-launcher";
    }

    public Map<String, Object> schema() {
        return role == LauncherConfig.Role.CLIENT ? ClientConfigDraft.schema() : ServerConfigDraft.schema();
    }

    public synchronized Map<String, Object> currentConfig() {
        Map<String, Object> defaults = role == LauncherConfig.Role.CLIENT
                ? ClientConfigDraft.defaults() : ServerConfigDraft.defaults();
        if (savedState == null) return defaults;
        return deepMerge(defaults, savedState);
    }

    public synchronized Map<String, Object> save(Map<String, Object> form) throws LauncherException {
        if (form == null) throw new LauncherException(400, "invalid_json", "请求体必须是 JSON 对象");
        Map<String, Object> normalized;
        List<Map<String, String>> errors;
        if (role == LauncherConfig.Role.CLIENT) {
            ClientConfigDraft.Result result = ClientConfigDraft.validate(form, workDir);
            normalized = result.config;
            errors = result.errors;
        } else {
            ServerConfigDraft.Result result = ServerConfigDraft.validate(form, workDir);
            normalized = result.config;
            errors = result.errors;
        }
        remember(form);
        if (!errors.isEmpty()) {
            throw new LauncherException(400, "invalid_config", "配置校验失败", errors);
        }
        writeConfig(normalized);
        this.panelUrl = panelUrlFrom(normalized);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("ok", true);
        response.put("configPath", configPath.toString());
        response.put("config", normalized);
        return response;
    }

    public synchronized Map<String, Object> start(Map<String, Object> form) throws LauncherException {
        if (running()) {
            throw new LauncherException(409, "already_running",
                    (role == LauncherConfig.Role.CLIENT ? "客户端" : "服务端") + "已经在运行，请先停止");
        }
        save(form);
        spawn();
        return status();
    }

    public synchronized Map<String, Object> stop() {
        stopProcess();
        return status();
    }

    public synchronized Map<String, Object> status() {
        boolean alive = running();
        Long code = null;
        long pid = -1;
        if (process != null) {
            if (alive) {
                pid = process.pid();
            } else {
                try {
                    code = (long) process.exitValue();
                } catch (IllegalThreadStateException ignored) {
                    code = exitCode;
                }
            }
        }
        String state = processState();
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("role", role == LauncherConfig.Role.CLIENT ? "client" : "server");
        status.put("running", alive);
        status.put("pid", alive ? pid : null);
        status.put("startedAt", startedAt > 0 ? startedAt : null);
        status.put("exitCode", alive ? null : code);
        status.put("state", state);
        status.put(role == LauncherConfig.Role.CLIENT ? "clientState" : "serverState", state);
        status.put("panelUrl", panelUrl);
        status.put("workDir", workDir.toString());
        status.put("configPath", Files.isRegularFile(configPath) ? configPath.toString() : null);
        status.put("logPath", Files.isRegularFile(logPath) ? logPath.toString() : null);
        status.put("logs", String.join("\n", logLines));
        return status;
    }

    public synchronized Map<String, Object> importFile(String kind, String content) throws LauncherException {
        return importFile(kind, content, null);
    }

    public synchronized Map<String, Object> importFile(String kind, String content, String suggestedName)
            throws LauncherException {
        if (kind == null || content == null) {
            throw new LauncherException(400, "invalid_import", "kind 与 content 必填");
        }
        if (content.length() > MAX_IMPORT_BYTES) {
            throw new LauncherException(413, "too_large", "文件内容超过导入上限");
        }
        if (role == LauncherConfig.Role.SERVER) {
            return importServerFile(kind, content, suggestedName);
        }
        String fileName;
        String data;
        switch (kind) {
            case "publicKey": {
                String pem = content.strip();
                if (!pem.startsWith("-----BEGIN PUBLIC KEY-----") || !pem.endsWith("-----END PUBLIC KEY-----")) {
                    throw new LauncherException(400, "invalid_public_key",
                            "不是合法的 PEM 公钥（需 BEGIN/END PUBLIC KEY）");
                }
                fileName = "server-public.pem";
                data = pem + "\n";
                break;
            }
            case "credential": {
                String token = validToken(content, "invalid_credential", "凭据");
                fileName = "client.token";
                data = token + "\n";
                break;
            }
            case "panelToken": {
                String token = validToken(content, "invalid_token", "令牌");
                fileName = "panel.token";
                data = token + "\n";
                break;
            }
            case "panelTokenFile":
                return importFile("panelToken", content);
            default:
                throw new LauncherException(400, "invalid_import", "未知的导入类型：" + kind);
        }
        Path target = workDir.resolve(fileName).normalize();
        if (!target.startsWith(workDir)) {
            throw new LauncherException(400, "invalid_import", "非法目标路径");
        }
        try {
            Files.createDirectories(workDir);
            Files.writeString(target, data, StandardCharsets.UTF_8);
        } catch (IOException error) {
            throw new LauncherException(500, "import_failed", "写入文件失败：" + error.getMessage());
        }
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("path", "./" + fileName);
        response.put("size", data.getBytes(StandardCharsets.UTF_8).length);
        return response;
    }

    private Map<String, Object> importServerFile(String kind, String content, String suggestedName)
            throws LauncherException {
        String fileName;
        byte[] bytes;
        switch (kind) {
            case "identity": {
                String compact = content.strip().replaceAll("\\s+", "");
                if (compact.startsWith("data:")) {
                    int comma = compact.indexOf(',');
                    if (comma >= 0) compact = compact.substring(comma + 1);
                }
                try {
                    bytes = Base64.getDecoder().decode(compact);
                } catch (IllegalArgumentException error) {
                    throw new LauncherException(400, "invalid_identity", "身份内容必须是 base64 编码的 PKCS#12 文件");
                }
                if (bytes.length == 0 || bytes.length > MAX_IDENTITY_BYTES) {
                    throw new LauncherException(400, "invalid_identity",
                            "身份文件为空或超过 " + (MAX_IDENTITY_BYTES / 1024) + " KiB 上限");
                }
                Path temporary = workDir.resolve(".identity-import.tmp");
                try {
                    Files.createDirectories(workDir);
                    Files.write(temporary, bytes);
                    Tls.publicKeyPem(temporary);
                } catch (Exception error) {
                    try {
                        Files.deleteIfExists(temporary);
                    } catch (IOException ignored) {
                        // 清理失败不影响错误返回
                    }
                    throw new LauncherException(400, "invalid_identity",
                            "不是合法的 PKCS#12 身份文件：" + error.getMessage());
                } finally {
                    try {
                        Files.deleteIfExists(temporary);
                    } catch (IOException ignored) {
                        // 清理失败不影响结果
                    }
                }
                fileName = "identity.p12";
                break;
            }
            case "credential": {
                String token = validToken(content, "invalid_credential", "凭据");
                fileName = serverCredentialName(suggestedName);
                bytes = (token + "\n").getBytes(StandardCharsets.UTF_8);
                break;
            }
            case "panelToken": {
                String token = validToken(content, "invalid_token", "令牌");
                fileName = "panel.token";
                bytes = (token + "\n").getBytes(StandardCharsets.UTF_8);
                break;
            }
            case "panelTokenFile":
                return importServerFile("panelToken", content, suggestedName);
            default:
                throw new LauncherException(400, "invalid_import", "未知的导入类型：" + kind);
        }
        Path target = workDir.resolve(fileName).normalize();
        if (!target.startsWith(workDir)) {
            throw new LauncherException(400, "invalid_import", "非法目标路径");
        }
        try {
            Files.createDirectories(workDir);
            Files.write(target, bytes);
        } catch (IOException error) {
            throw new LauncherException(500, "import_failed", "写入文件失败：" + error.getMessage());
        }
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("path", "./" + fileName);
        response.put("size", bytes.length);
        return response;
    }

    private static String serverCredentialName(String suggested) throws LauncherException {
        if (suggested == null || suggested.isBlank()) return "client.token";
        String name = suggested.strip();
        if (name.endsWith(".token")) name = name.substring(0, name.length() - ".token".length());
        if (!name.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,63}") || name.contains("..")) {
            throw new LauncherException(400, "invalid_import",
                    "凭据文件名仅允许字母、数字、点、下划线和短横线");
        }
        return name + ".token";
    }

    private static String validToken(String content, String code, String label) throws LauncherException {
        String token = content.strip();
        if (token.isEmpty() || token.length() > 4096) {
            throw new LauncherException(400, code, label + "内容为空或过长");
        }
        if (token.indexOf('\n') >= 0 || token.indexOf('\r') >= 0) {
            throw new LauncherException(400, code, label + "应为单行文本");
        }
        return token;
    }

    public synchronized void close() {
        stopProcess();
    }

    private boolean running() {
        return process != null && process.isAlive();
    }

    private void remember(Map<String, Object> form) throws LauncherException {
        try {
            Map<String, Object> copy = JSON.convertValue(form, new TypeReference<Map<String, Object>>() {
            });
            this.savedState = copy;
            Files.createDirectories(workDir);
            Files.writeString(statePath, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(copy) + "\n",
                    StandardCharsets.UTF_8);
        } catch (IOException | IllegalArgumentException error) {
            throw new LauncherException(500, "state_failed", "保存配置草稿失败：" + error.getMessage());
        }
    }

    private Map<String, Object> readSavedState() {
        if (!Files.isRegularFile(statePath)) return null;
        try {
            return JSON.readValue(Files.readString(statePath, StandardCharsets.UTF_8),
                    new TypeReference<Map<String, Object>>() {
                    });
        } catch (IOException | RuntimeException error) {
            return null;
        }
    }

    private void writeConfig(Map<String, Object> config) throws LauncherException {
        String fileName = role == LauncherConfig.Role.CLIENT ? "client.yml" : "server.yml";
        Path temporary = workDir.resolve(fileName + ".tmp");
        try {
            Files.createDirectories(workDir);
            String yaml = role == LauncherConfig.Role.CLIENT
                    ? ClientConfigDraft.yaml(config) : ServerConfigDraft.yaml(config);
            Files.writeString(temporary, yaml, StandardCharsets.UTF_8);
            try {
                if (role == LauncherConfig.Role.CLIENT) {
                    new Settings.Client(temporary);
                } else {
                    new Settings.Server(temporary);
                }
            } catch (IOException | RuntimeException error) {
                Files.deleteIfExists(temporary);
                List<Map<String, String>> errors = new ArrayList<>();
                Map<String, String> item = new LinkedHashMap<>();
                item.put("field", "config");
                item.put("message", String.valueOf(error.getMessage()));
                errors.add(item);
                throw new LauncherException(400, "invalid_config",
                        "配置未通过服务端校验：" + error.getMessage(), errors);
            }
            try {
                Files.move(temporary, configPath, StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicError) {
                Files.move(temporary, configPath, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (LauncherException error) {
            throw error;
        } catch (IOException error) {
            throw new LauncherException(500, "write_failed", "写入 " + fileName + " 失败：" + error.getMessage());
        }
    }

    private void spawn() throws LauncherException {
        Path javaBin = Path.of(System.getProperty("java.home"), "bin", isWindows() ? "java.exe" : "java");
        List<String> classpath = new ArrayList<>();
        for (String entry : System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))) {
            if (entry.isEmpty()) continue;
            classpath.add(new File(entry).getAbsolutePath());
        }
        Path tmp = workDir.resolve("tmp");
        try {
            Files.createDirectories(tmp);
        } catch (IOException error) {
            throw new LauncherException(500, "spawn_failed", "创建临时目录失败：" + error.getMessage());
        }
        String roleName = role == LauncherConfig.Role.CLIENT ? "client" : "server";
        List<String> command = new ArrayList<>();
        command.add(javaBin.toString());
        command.add("-Dfile.encoding=UTF-8");
        command.add("-Djava.io.tmpdir=" + tmp);
        command.add("-Dio.netty.native.workdir=" + tmp);
        command.add("-cp");
        command.add(String.join(File.pathSeparator, classpath));
        command.add("tunnel.quic.bootstrap.Main");
        command.add(roleName);
        command.add(configPath.getFileName().toString());
        ProcessBuilder builder = new ProcessBuilder(command)
                .directory(workDir.toFile())
                .redirectErrorStream(true);
        Process started;
        try {
            started = builder.start();
        } catch (IOException error) {
            throw new LauncherException(500, "spawn_failed", "启动" + roleLabel() + "失败：" + error.getMessage());
        }
        BufferedWriter writer;
        try {
            writer = Files.newBufferedWriter(logPath, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            writer.write("--- start " + Instant.now() + " ---");
            writer.newLine();
            writer.flush();
        } catch (IOException error) {
            started.destroyForcibly();
            throw new LauncherException(500, "spawn_failed", "创建" + roleLabel() + "日志失败：" + error.getMessage());
        }
        this.process = started;
        this.startedAt = System.currentTimeMillis();
        this.exitCode = null;
        synchronized (this) {
            logLines.clear();
        }
        Thread pump = new Thread(() -> {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(started.getInputStream(), StandardCharsets.UTF_8));
                 BufferedWriter out = writer) {
                String line;
                while ((line = reader.readLine()) != null) {
                    out.write(line);
                    out.newLine();
                    out.flush();
                    synchronized (LauncherService.this) {
                        logLines.addLast(line);
                        while (logLines.size() > MAX_LOG_LINES) logLines.removeFirst();
                    }
                }
            } catch (IOException ignored) {
                // 进程结束或输出流关闭
            } finally {
                try {
                    started.waitFor();
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                }
                synchronized (LauncherService.this) {
                    try {
                        exitCode = (long) started.exitValue();
                    } catch (IllegalThreadStateException ignored) {
                        // 仍在运行
                    }
                }
            }
        }, "launcher-" + roleName + "-log");
        pump.setDaemon(true);
        pump.start();
    }

    private String roleLabel() {
        return role == LauncherConfig.Role.CLIENT ? "客户端" : "服务端";
    }

    private void stopProcess() {
        Process current = process;
        if (current == null) return;
        if (current.isAlive()) {
            current.destroy();
            try {
                if (!current.waitFor(5, TimeUnit.SECONDS)) {
                    current.destroyForcibly();
                    current.waitFor(2, TimeUnit.SECONDS);
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                current.destroyForcibly();
            }
        }
        try {
            exitCode = (long) current.exitValue();
        } catch (IllegalThreadStateException ignored) {
            // 进程还没完全退出
        }
    }

    private String processState() {
        List<String> snapshot;
        synchronized (this) {
            snapshot = new ArrayList<>(logLines);
        }
        for (int i = snapshot.size() - 1; i >= 0; i--) {
            Matcher matcher = STATE_LINE.matcher(snapshot.get(i));
            if (matcher.find()) return matcher.group(1);
        }
        return null;
    }

    private static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
    }

    private String panelUrlFrom(Map<String, Object> config) {
        if (config == null) return null;
        Object rawPanel = config.get("panel");
        if (!(rawPanel instanceof Map)) return null;
        Map<?, ?> panel = (Map<?, ?>) rawPanel;
        Object enabled = panel.get("enabled");
        if (enabled instanceof Boolean && !((Boolean) enabled)) return null;
        boolean serverRole = role == LauncherConfig.Role.SERVER;
        Object listenRaw = panel.get("listen");
        String listen = listenRaw instanceof String ? ((String) listenRaw).strip()
                : (serverRole ? "127.0.0.1:9090" : "127.0.0.1:9091");
        if (!ClientConfigDraft.validAddress(listen)) return null;
        int split = listen.lastIndexOf(':');
        String host = listen.substring(0, split);
        if (host.startsWith("[") && host.endsWith("]")) host = host.substring(1, host.length() - 1);
        String port = listen.substring(split + 1);
        if (host.equals("0.0.0.0") || host.equals("::")) host = "127.0.0.1";
        String urlHost = host.indexOf(':') >= 0 ? "[" + host + "]" : host;
        return "http://" + urlHost + ":" + port + "/";
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> deepMerge(Map<String, Object> base, Map<String, Object> overlay) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : base.entrySet()) {
            Object value = entry.getValue();
            Object other = overlay.get(entry.getKey());
            if (value instanceof Map && other instanceof Map) {
                result.put(entry.getKey(), deepMerge((Map<String, Object>) value, (Map<String, Object>) other));
            } else if (other != null) {
                result.put(entry.getKey(), other);
            } else {
                result.put(entry.getKey(), value);
            }
        }
        for (Map.Entry<String, Object> entry : overlay.entrySet()) {
            if (!result.containsKey(entry.getKey())) result.put(entry.getKey(), entry.getValue());
        }
        return result;
    }
}
