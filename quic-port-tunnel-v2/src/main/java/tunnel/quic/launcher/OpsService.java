package tunnel.quic.launcher;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import tunnel.quic.transport.quic.Tls;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.Key;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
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
 * 一键部署与管理台：在本地维护客户端和服务端配置、SSH 信息，保存后生成 client.yml/server.yml，
 * 一键上传程序与配置到远程服务端并启动远端服务端和本机客户端。观测面板不随本模式启动。
 */
public final class OpsService implements LauncherBackend {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_LOG_LINES = 400;
    private static final int MAX_IMPORT_BYTES = 192 * 1024;
    private static final int MAX_IDENTITY_BYTES = 128 * 1024;
    private static final Pattern STATE_LINE = Pattern.compile("\\b(?:state|server)=([A-Z_]+)");
    private static final Pattern SAFE_USER = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final Pattern SAFE_REMOTE_DIR = Pattern.compile("/[A-Za-z0-9._/-]+");
    private static final Pattern SAFE_RELATIVE_FILE = Pattern.compile("[A-Za-z0-9._/-]+");

    private final Path workDir;
    private final Path statePath;
    private final Path clientConfigPath;
    private final Path serverConfigPath;
    private final Path clientLogPath;
    private final Path serverPublicKeyPath;
    private final Deque<String> clientLogs = new ArrayDeque<>();
    private Map<String, Object> savedState;

    private Process clientProcess;
    private long clientStartedAt;
    private Long clientExitCode;

    private volatile String remoteState = "STOPPED";
    private volatile String remoteOutput = "";
    private volatile String remoteError;
    private volatile long remoteUpdatedAt;

    public OpsService(Path workDir) throws IOException {
        this.workDir = workDir.toAbsolutePath().normalize();
        Files.createDirectories(this.workDir);
        this.statePath = this.workDir.resolve("ops.config.json");
        this.clientConfigPath = this.workDir.resolve("client.yml");
        this.serverConfigPath = this.workDir.resolve("server.yml");
        this.clientLogPath = this.workDir.resolve("client.log");
        this.serverPublicKeyPath = this.workDir.resolve("server-public.pem");
        this.savedState = readSavedState();
    }

    public Path workDir() {
        return workDir;
    }

    @Override
    public String healthRole() {
        return "ops-launcher";
    }

    @Override
    public Map<String, Object> schema() {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("role", "ops");
        List<Map<String, Object>> groups = new ArrayList<>();
        List<Map<String, Object>> fields = new ArrayList<>();

        Map<String, Object> sshGroup = new LinkedHashMap<>();
        sshGroup.put("id", "ssh");
        sshGroup.put("title", "SSH 远程部署");
        sshGroup.put("description", "远程目标服务器的 SSH 连接信息；只需配置一次，一键部署/启动时自动上传程序、配置和凭据并管理远端进程。");
        groups.add(sshGroup);
        fields.add(sshField("ssh.host", "ssh", "远程服务器地址", "text", true, "", null, null,
                "212.64.14.155", "远程目标服务器 IP 或域名，需支持本机 ssh/scp 密钥登录。", null, null));
        fields.add(sshField("ssh.port", "ssh", "SSH 端口", "number", false, 22, 1, 65535,
                null, "远程服务器 SSH 端口，默认 22。", null, "端口"));
        fields.add(sshField("ssh.user", "ssh", "SSH 用户", "text", true, "root", null, null,
                "root", "远程登录用户（需要远程目录读写权限；使用 root 可直接管理目录和进程）。", null, null));
        fields.add(sshField("ssh.identityFile", "ssh", "SSH 私钥文件", "path", true, "./ssh-key.pem", null, null,
                "./ssh-key.pem", "本机 OpenSSH 私钥路径（绝对路径或相对本工作目录）；也可点“导入文件”保存到工作目录。文件不存在时会尝试使用 ~/.ssh/id_ed25519、id_rsa、id_ecdsa。", "sshKey", null));
        fields.add(sshField("ssh.remoteDir", "ssh", "远程部署目录", "text", true, "/root/tunnel", null, null,
                "/root/tunnel", "远程 Linux 上的绝对目录：程序在 build/ 与 lib/，配置在 config/，日志与 PID 保存在这里。", null, null));
        fields.add(sshField("ssh.javaOptions", "ssh", "远端 Java 参数", "text", false, "-Xmx128m -Dfile.encoding=UTF-8", null, null,
                "-Xmx128m", "传给远端 java 进程的启动参数；留空时仅使用 -Dfile.encoding=UTF-8。", null, null));

        Map<String, Object> clientSchema = ClientConfigDraft.schema();
        Map<String, Object> serverSchema = ServerConfigDraft.schema();
        appendRoleSchema(clientSchema, "client", "客户端", groups, fields, true);
        appendRoleSchema(serverSchema, "server", "服务端", groups, fields, false);

        root.put("groups", groups);
        root.put("fields", fields);
        root.put("mappings", clientSchema.get("mappings"));
        root.put("clients", serverSchema.get("clients"));
        root.put("defaults", defaults());
        return root;
    }

    @SuppressWarnings("unchecked")
    private static void appendRoleSchema(Map<String, Object> source, String namespace, String label,
                                         List<Map<String, Object>> groups, List<Map<String, Object>> fields,
                                         boolean clientRole) {
        List<Map<String, Object>> sourceGroups = (List<Map<String, Object>>) source.get("groups");
        for (Map<String, Object> sourceGroup : sourceGroups) {
            String originalId = String.valueOf(sourceGroup.get("id"));
            if ("panel".equals(originalId)) continue;
            Map<String, Object> group = new LinkedHashMap<>(sourceGroup);
            group.put("id", namespace + "-" + originalId);
            group.put("namespace", namespace);
            group.put("title", label + " · " + sourceGroup.get("title"));
            if ("mappings".equals(originalId)) group.put("kind", "mappings");
            if ("clients".equals(originalId)) group.put("kind", "clients");
            groups.add(group);
        }
        List<Map<String, Object>> sourceFields = (List<Map<String, Object>>) source.get("fields");
        for (Map<String, Object> sourceField : sourceFields) {
            String path = String.valueOf(sourceField.get("path"));
            String group = String.valueOf(sourceField.get("group"));
            if ("panel".equals(group)) continue;
            if (clientRole && "server.trustedPublicKeyFile".equals(path)) continue;
            Map<String, Object> field = new LinkedHashMap<>(sourceField);
            field.put("path", namespace + "." + path);
            field.put("group", namespace + "-" + group);
            if (clientRole && "server.credentialFile".equals(path)) {
                field.put("help", "客户端登录凭据。留空或本地文件不存在时，保存/启动会自动尝试从远端同名文件获取，"
                        + "获取不到则自动生成随机令牌并与服务端凭据自动对齐。");
            }
            if ("identityFile".equals(path)) {
                field.put("help", "服务端 PKCS#12 身份文件。本地不存在时，保存/启动会自动尝试从远端 config/identity.p12 获取，"
                        + "远端也没有则自动生成新身份并导出客户端公钥，无需手工导入。");
            }
            fields.add(field);
        }
    }

    private static Map<String, Object> sshField(String path, String group, String label, String type,
                                                boolean required, Object defaultValue, Integer min, Integer max,
                                                String placeholder, String help, String importKind, String unit) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("path", path);
        field.put("group", group);
        field.put("label", label);
        field.put("type", type);
        field.put("required", required);
        field.put("default", defaultValue);
        if (min != null) field.put("min", min);
        if (max != null) field.put("max", max);
        if (placeholder != null) field.put("placeholder", placeholder);
        field.put("help", help);
        if (unit != null) field.put("unit", unit);
        if (importKind != null) field.put("importKind", importKind);
        return field;
    }

    private static Map<String, Object> sshDefaults() {
        Map<String, Object> ssh = new LinkedHashMap<>();
        ssh.put("host", "");
        ssh.put("port", 22);
        ssh.put("user", "root");
        ssh.put("identityFile", "./ssh-key.pem");
        ssh.put("remoteDir", "/root/tunnel");
        ssh.put("javaOptions", "-Xmx128m -Dfile.encoding=UTF-8");
        return ssh;
    }

    public static Map<String, Object> defaults() {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("ssh", sshDefaults());
        Map<String, Object> client = ClientConfigDraft.defaults();
        client.remove("panel");
        Map<String, Object> clientServer = new LinkedHashMap<>(mapOf(client.get("server")));
        clientServer.put("trustedPublicKeyFile", "./server-public.pem");
        client.put("server", clientServer);
        root.put("client", client);
        Map<String, Object> server = ServerConfigDraft.defaults();
        server.remove("panel");
        root.put("server", server);
        return root;
    }

    @Override
    public synchronized Map<String, Object> currentConfig() {
        Map<String, Object> merged = deepMerge(defaults(), savedState == null ? Map.of() : savedState);
        Map<String, Object> clean = new LinkedHashMap<>();
        clean.put("ssh", merged.get("ssh"));
        clean.put("client", merged.get("client"));
        clean.put("server", merged.get("server"));
        return clean;
    }

    @Override
    public synchronized Map<String, Object> save(Map<String, Object> form) throws LauncherException {
        Validation validation = persist(form);
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("ok", true);
        response.put("configPath", workDir.toString() + " (client.yml / server.yml)");
        response.put("config", validation.normalized());
        return response;
    }

    @Override
    public synchronized Map<String, Object> start(Map<String, Object> form) throws LauncherException {
        Validation validation = persist(form);
        try {
            deployRemote(validation.ssh, validation.server);
        } catch (LauncherException error) {
            remoteState = "ERROR";
            remoteError = error.getMessage();
            remoteUpdatedAt = System.currentTimeMillis();
            throw error;
        }
        stopLocalProcess();
        spawnLocal();
        return status();
    }

    @Override
    public synchronized Map<String, Object> stop() {
        stopLocalProcess();
        stopRemote();
        return status();
    }

    @Override
    public synchronized Map<String, Object> status() {
        boolean localAlive = localRunning();
        Long localExit = currentLocalExit();
        String localState = localProcessState();
        boolean remoteRunning = "RUNNING".equals(remoteState);
        boolean running = localAlive || remoteRunning;
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("role", "ops");
        status.put("running", running);
        status.put("pid", localAlive ? clientProcess.pid() : null);
        status.put("startedAt", clientStartedAt > 0 ? clientStartedAt : null);
        status.put("exitCode", localAlive ? null : localExit);
        status.put("state", combinedState(remoteState, localAlive, localState));
        status.put("clientState", localState);
        status.put("remoteState", remoteState);
        status.put("workDir", workDir.toString());
        status.put("configPath", Files.isRegularFile(clientConfigPath) && Files.isRegularFile(serverConfigPath)
                ? "client.yml + server.yml" : null);
        status.put("clientConfigPath", Files.isRegularFile(clientConfigPath) ? clientConfigPath.toString() : null);
        status.put("serverConfigPath", Files.isRegularFile(serverConfigPath) ? serverConfigPath.toString() : null);
        status.put("logPath", Files.isRegularFile(clientLogPath) ? clientLogPath.toString() : null);
        status.put("logs", combinedLogs());
        Map<String, Object> remote = new LinkedHashMap<>();
        Map<String, Object> ssh = savedState == null ? Map.of() : mapOf(savedState.get("ssh"));
        remote.put("state", remoteState);
        remote.put("host", ssh.get("host"));
        remote.put("remoteDir", ssh.get("remoteDir"));
        remote.put("error", remoteError);
        remote.put("output", remoteOutput);
        remote.put("updatedAt", remoteUpdatedAt > 0 ? remoteUpdatedAt : null);
        status.put("remote", remote);
        Map<String, Object> client = new LinkedHashMap<>();
        client.put("running", localAlive);
        client.put("pid", localAlive ? clientProcess.pid() : null);
        client.put("state", localState);
        client.put("exitCode", localAlive ? null : localExit);
        status.put("client", client);
        return status;
    }

    private static String combinedState(String remoteState, boolean localAlive, String localState) {
        String local = localAlive ? (localState == null ? "STARTING" : localState) : "STOPPED";
        String remote = "ERROR".equals(remoteState) ? "ERROR" : remoteState;
        return "SERVER=" + remote + " · CLIENT=" + local;
    }

    private String combinedLogs() {
        StringBuilder out = new StringBuilder();
        synchronized (this) {
            out.append("--- local client ---");
            if (!clientLogs.isEmpty()) out.append('\n').append(String.join("\n", clientLogs));
        }
        if (remoteError != null && !remoteError.isBlank()) {
            out.append("\n--- remote server error ---\n").append(remoteError);
        }
        if (remoteOutput != null && !remoteOutput.isBlank()) {
            out.append("\n--- remote server ---\n").append(remoteOutput);
        }
        if (out.toString().equals("--- local client ---")) return "";
        return out.toString();
    }

    public synchronized Map<String, Object> importFile(String kind, String content) throws LauncherException {
        return importFile(kind, content, null);
    }

    @Override
    public synchronized Map<String, Object> importFile(String kind, String content, String fileName)
            throws LauncherException {
        if (kind == null || content == null) {
            throw new LauncherException(400, "invalid_import", "kind 与 content 必填");
        }
        if (content.length() > MAX_IMPORT_BYTES) {
            throw new LauncherException(413, "too_large", "文件内容超过导入上限");
        }
        String targetName;
        String data;
        switch (kind) {
            case "sshKey": {
                String key = content.strip();
                if (!key.contains("PRIVATE KEY") || key.length() > MAX_IMPORT_BYTES) {
                    throw new LauncherException(400, "invalid_ssh_key", "不是合法的 OpenSSH 私钥文件");
                }
                targetName = "ssh-key.pem";
                data = key + "\n";
                break;
            }
            case "identity": {
                String compact = content.strip().replaceAll("\\s+", "");
                if (compact.startsWith("data:")) {
                    int comma = compact.indexOf(',');
                    if (comma >= 0) compact = compact.substring(comma + 1);
                }
                byte[] bytes;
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
                    try { Files.deleteIfExists(temporary); } catch (IOException ignored) { }
                    throw new LauncherException(400, "invalid_identity",
                            "不是合法的 PKCS#12 身份文件：" + error.getMessage());
                } finally {
                    try { Files.deleteIfExists(temporary); } catch (IOException ignored) { }
                }
                targetName = "identity.p12";
                data = null;
                try {
                    Path target = workDir.resolve(targetName);
                    Files.createDirectories(workDir);
                    Files.write(target, bytes);
                    restrictPrivateKey(target);
                    Files.writeString(serverPublicKeyPath, Tls.publicKeyPem(target), StandardCharsets.UTF_8);
                } catch (Exception error) {
                    throw new LauncherException(500, "import_failed", "写入身份文件失败：" + error.getMessage());
                }
                break;
            }
            case "credential": {
                String token = validToken(content, "invalid_credential", "凭据");
                targetName = credentialName(fileName);
                data = token + "\n";
                break;
            }
            case "panelToken": {
                String token = validToken(content, "invalid_token", "令牌");
                targetName = "panel.token";
                data = token + "\n";
                break;
            }
            default:
                throw new LauncherException(400, "invalid_import", "未知的导入类型：" + kind);
        }
        if (data != null) {
            Path target = workDir.resolve(targetName).normalize();
            if (!target.startsWith(workDir)) {
                throw new LauncherException(400, "invalid_import", "非法目标路径");
            }
            try {
                Files.createDirectories(workDir);
                Files.writeString(target, data, StandardCharsets.UTF_8);
                if ("sshKey".equals(kind)) restrictPrivateKey(target);
            } catch (IOException error) {
                throw new LauncherException(500, "import_failed", "写入文件失败：" + error.getMessage());
            }
        }
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("path", "./" + targetName);
        long size;
        try {
            size = Files.size(workDir.resolve(targetName));
        } catch (IOException error) {
            size = 0;
        }
        response.put("size", size);
        return response;
    }

    private static String credentialName(String suggested) throws LauncherException {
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

    /* ---------------- validation ---------------- */

    private static final class Validation {
        final Map<String, Object> ssh;
        final Map<String, Object> client;
        final Map<String, Object> server;
        final List<Map<String, String>> errors;

        Validation(Map<String, Object> ssh, Map<String, Object> client, Map<String, Object> server,
                   List<Map<String, String>> errors) {
            this.ssh = ssh;
            this.client = client;
            this.server = server;
            this.errors = errors;
        }

        Map<String, Object> normalized() {
            Map<String, Object> root = new LinkedHashMap<>();
            root.put("ssh", ssh);
            root.put("client", client);
            root.put("server", server);
            return root;
        }
    }

    private Validation validate(Map<String, Object> form) {
        Map<String, Object> root = form == null ? Map.of() : form;
        List<Map<String, String>> errors = new ArrayList<>();
        Map<String, Object> ssh = validateSsh(mapOf(root.get("ssh")), errors);

        Map<String, Object> clientIn = new LinkedHashMap<>(mapOf(root.get("client")));
        Map<String, Object> serverIn = new LinkedHashMap<>(mapOf(root.get("server")));
        clientIn.put("panel", Map.of("enabled", false));
        serverIn.put("panel", Map.of("enabled", false));

        ServerConfigDraft.Result serverDraft = ServerConfigDraft.validate(serverIn, workDir);
        appendPrefixed(errors, "server.", serverDraft.errors);
        Map<String, Object> serverConfig = serverDraft.config;

        String identityText = stringValue(serverConfig.get("identityFile"));
        Path identityLocal = safeRelativeFile(identityText);
        if (!identityText.isEmpty() && identityLocal == null) {
            addError(errors, "server.identityFile", "需为工作目录内的相对路径（建议使用导入按钮）");
        }
        boolean identityValid = identityLocal != null && Files.isRegularFile(identityLocal);
        boolean publicKeyReady = false;
        if (identityValid) {
            try {
                String pem = Tls.publicKeyPem(identityLocal);
                Files.writeString(serverPublicKeyPath, pem, StandardCharsets.UTF_8);
                publicKeyReady = true;
            } catch (Exception error) {
                addError(errors, "server.identityFile", "无法导出公钥：" + error.getMessage());
            }
        }

        Object rawClients = serverConfig.get("clients");
        if (rawClients instanceof Map) {
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) rawClients).entrySet()) {
                Object value = entry.getValue();
                if (!(value instanceof Map)) continue;
                String credential = stringValue(((Map<?, ?>) value).get("credentialFile"));
                if (!credential.isEmpty() && safeRelativeFile(credential) == null) {
                    addError(errors, "server.clients", "客户端 " + entry.getKey()
                            + " 的 credentialFile 需为工作目录内的相对路径");
                }
            }
        }

        Map<String, Object> clientServer = new LinkedHashMap<>(mapOf(clientIn.get("server")));
        if (publicKeyReady || stringValue(clientServer.get("trustedPublicKeyFile")).isEmpty()) {
            clientServer.put("trustedPublicKeyFile", "./server-public.pem");
        }
        clientIn.put("server", clientServer);
        ClientConfigDraft.Result clientDraft = ClientConfigDraft.validate(clientIn, workDir);
        appendPrefixed(errors, "client.", clientDraft.errors);
        Map<String, Object> clientConfig = clientDraft.config;

        if (serverDraft.ok() && clientDraft.ok()) {
            crossValidate(clientConfig, serverConfig, errors);
        }
        return new Validation(ssh, clientConfig, serverConfig, errors);
    }

    @SuppressWarnings("unchecked")
    private void crossValidate(Map<String, Object> client, Map<String, Object> server,
                               List<Map<String, String>> errors) {
        String ct = stringValue(client.get("transport"));
        String st = stringValue(server.get("transport"));
        if (!ct.isEmpty() && !st.isEmpty() && !ct.equals(st)) {
            addError(errors, "server.transport", "传输协议必须与客户端一致（客户端为 " + ct + "）");
        }
        Map<String, Object> cl = mapOf(client.get("limits"));
        Map<String, Object> sl = mapOf(server.get("limits"));
        if (cl.get("maxDatagram") != null && sl.get("maxDatagram") != null
                && !cl.get("maxDatagram").equals(sl.get("maxDatagram"))) {
            addError(errors, "server.limits.maxDatagram", "maxDatagram 必须与客户端一致");
        }
        Map<String, Object> cs = mapOf(client.get("server"));
        String clientId = stringValue(cs.get("clientId"));
        Number connections = numberValue(cs.get("connections"));
        Number sessions = numberValue(sl.get("sessionsPerClient"));
        if (connections != null && sessions != null && connections.intValue() > sessions.intValue()) {
            addError(errors, "server.limits.sessionsPerClient",
                    "不能小于客户端 server.connections（" + connections + "）");
        }
        Map<String, Object> permissions = mapOf(server.get("clients"));
        Object permissionRaw = permissions.get(clientId);
        if (!clientId.isEmpty() && !(permissionRaw instanceof Map)) {
            addError(errors, "server.clients", "服务端没有授权客户端 clientId=" + clientId);
            return;
        }
        if (!(permissionRaw instanceof Map)) return;
        Map<String, Object> permission = (Map<String, Object>) permissionRaw;
        List<String> protocols = new ArrayList<>();
        Object rawProtocols = permission.get("protocols");
        if (rawProtocols instanceof List) {
            for (Object item : (List<?>) rawProtocols) protocols.add(String.valueOf(item));
        }
        List<?> ports = permission.get("ports") instanceof List ? (List<?>) permission.get("ports") : List.of();
        Object rawMappings = client.get("mappings");
        if (rawMappings instanceof List) {
            List<?> mappings = (List<?>) rawMappings;
            for (int i = 0; i < mappings.size(); i++) {
                Map<String, Object> mapping = mapOf(mappings.get(i));
                String protocol = stringValue(mapping.get("protocol"));
                if (!protocol.isEmpty() && !protocols.contains(protocol)) {
                    addError(errors, "client.mappings[" + i + "].protocol",
                            "协议 " + protocol + " 未在服务端 clients." + clientId + ".protocols 中授权");
                }
                Number port = numberValue(mapping.get("remotePort"));
                if (port != null && !portAllowed(ports, port.intValue())) {
                    addError(errors, "client.mappings[" + i + "].remotePort",
                            "端口 " + port + " 未在服务端 clients." + clientId + ".ports 中授权");
                }
            }
        }
        Path clientCredential = resolveLocal(stringValue(cs.get("credentialFile")));
        Path serverCredential = safeRelativeFile(stringValue(permission.get("credentialFile")));
        if (clientCredential != null && serverCredential != null
                && Files.isRegularFile(clientCredential) && Files.isRegularFile(serverCredential)) {
            try {
                String a = Files.readString(clientCredential, StandardCharsets.UTF_8).strip();
                String b = Files.readString(serverCredential, StandardCharsets.UTF_8).strip();
                if (!a.equals(b)) {
                    addError(errors, "client.server.credentialFile",
                            "凭据内容与服务端 clients." + clientId + ".credentialFile 不一致");
                }
            } catch (IOException ignored) {
                // 文件读取错误已由配置草稿校验报告
            }
        }
    }

    private static boolean portAllowed(List<?> ports, int port) {
        for (Object item : ports) {
            if (item instanceof Number) {
                if (((Number) item).intValue() == port) return true;
            } else {
                String text = String.valueOf(item);
                String[] ends = text.split("-", -1);
                try {
                    int start = Integer.parseInt(ends[0]);
                    int end = ends.length > 1 ? Integer.parseInt(ends[1]) : start;
                    if (port >= start && port <= end) return true;
                } catch (NumberFormatException ignored) {
                    // 忽略格式错误项
                }
            }
        }
        return false;
    }

    private Map<String, Object> validateSsh(Map<String, Object> input, List<Map<String, String>> errors) {
        Map<String, Object> ssh = new LinkedHashMap<>();
        String host = requiredText(input.get("host"), "ssh.host", "远程服务器地址", errors);
        if (!host.isEmpty() && (host.startsWith("-") || host.chars().anyMatch(Character::isWhitespace))) {
            addError(errors, "ssh.host", "远程服务器地址不能包含空白或特殊前缀");
        }
        ssh.put("host", host);
        int port = integerValue(input.get("port"), 22, "ssh.port", "SSH 端口", 1, 65535, errors);
        ssh.put("port", port);
        String user = requiredText(input.get("user"), "ssh.user", "SSH 用户", errors);
        if (!user.isEmpty() && (!SAFE_USER.matcher(user).matches() || user.startsWith("-"))) {
            addError(errors, "ssh.user", "SSH 用户仅允许字母、数字、点、下划线和短横线");
        }
        ssh.put("user", user);
        String key = requiredText(input.get("identityFile"), "ssh.identityFile", "SSH 私钥文件", errors);
        if (!key.isEmpty()) {
            Path resolved = resolveLocal(key);
            if (resolved == null || !Files.isRegularFile(resolved)) {
                addError(errors, "ssh.identityFile", "SSH 私钥文件不存在：" + key);
            }
        }
        ssh.put("identityFile", key);
        String remoteDir = requiredText(input.get("remoteDir"), "ssh.remoteDir", "远程部署目录", errors);
        if (!remoteDir.isEmpty()) {
            String normalized = remoteDir;
            while (normalized.length() > 1 && normalized.endsWith("/")) {
                normalized = normalized.substring(0, normalized.length() - 1);
            }
            if (!normalized.startsWith("/") || "/".equals(normalized)
                    || !SAFE_REMOTE_DIR.matcher(normalized).matches()
                    || normalized.contains("//") || normalized.contains("/../")
                    || normalized.endsWith("/..") || normalized.contains("/./") || normalized.endsWith("/.")) {
                addError(errors, "ssh.remoteDir", "远程部署目录必须是安全的 Linux 绝对路径（例如 /root/tunnel）");
            } else {
                remoteDir = normalized;
            }
        }
        ssh.put("remoteDir", remoteDir);
        String javaOptions = optionalText(input.get("javaOptions"), "-Xmx128m -Dfile.encoding=UTF-8");
        if (javaOptions.length() > 512 || javaOptions.indexOf('\n') >= 0 || javaOptions.indexOf('\r') >= 0) {
            addError(errors, "ssh.javaOptions", "Java 参数过长或包含换行");
            javaOptions = "-Xmx128m -Dfile.encoding=UTF-8";
        }
        ssh.put("javaOptions", javaOptions);
        return ssh;
    }

    private Validation persist(Map<String, Object> form) throws LauncherException {
        if (form == null) throw new LauncherException(400, "invalid_json", "请求体必须是 JSON 对象");
        Map<String, Object> working;
        try {
            working = JSON.convertValue(form, new TypeReference<Map<String, Object>>() { });
        } catch (IllegalArgumentException error) {
            throw new LauncherException(400, "invalid_json", "请求体必须是 JSON 对象");
        }
        ensureLocalSecrets(working);
        Validation validation = validate(working);
        remember(working);
        if (!validation.errors.isEmpty()) {
            throw new LauncherException(400, "invalid_config", "配置校验失败", validation.errors);
        }
        writeText(clientConfigPath, ClientConfigDraft.yaml(validation.client));
        writeText(serverConfigPath, ServerConfigDraft.yaml(validation.server));
        return validation;
    }

    /**
     * 自动准备本地身份/凭据文件：优先从远端已有部署获取，获取不到则自动生成。
     * 免去手工寻找和导入 identity.p12、client.token 等敏感文件。
     */
    private void ensureLocalSecrets(Map<String, Object> form) throws LauncherException {
        Map<String, Object> ssh = new LinkedHashMap<>(mapOf(form.get("ssh")));
        String keyText = stringValue(ssh.get("identityFile"));
        Path keyPath = resolveLocal(keyText);
        if (keyPath == null || !Files.isRegularFile(keyPath)) {
            Path home = Path.of(System.getProperty("user.home", ""));
            for (String name : List.of("id_ed25519", "id_rsa", "id_ecdsa")) {
                Path candidate = home.resolve(".ssh").resolve(name);
                if (Files.isRegularFile(candidate)) {
                    ssh.put("identityFile", candidate.toAbsolutePath().normalize().toString());
                    break;
                }
            }
        }
        form.put("ssh", ssh);

        SecretFetcher remote = new SecretFetcher(ssh);
        Map<String, Object> server = new LinkedHashMap<>(mapOf(form.get("server")));
        form.put("server", server);

        String identityRel = stringValue(server.get("identityFile"));
        Path identityLocal = safeRelativeFile(identityRel);
        if (identityLocal != null && !hasFileContent(identityLocal)) {
            String rel = relativeRemotePath(identityRel);
            boolean fetched = rel != null && remote.fetch(rel, identityLocal);
            if (!fetched) {
                try {
                    generateIdentity(identityLocal);
                } catch (Exception error) {
                    throw new LauncherException(500, "identity_generate_failed",
                            "自动生成服务端身份失败：" + rootMessage(error));
                }
            }
        }

        Map<String, Object> client = new LinkedHashMap<>(mapOf(form.get("client")));
        form.put("client", client);
        Map<String, Object> clientServer = new LinkedHashMap<>(mapOf(client.get("server")));
        client.put("server", clientServer);
        String clientId = stringValue(clientServer.get("clientId"));
        Path clientCredential = safeRelativeFile(stringValue(clientServer.get("credentialFile")));

        boolean paired = false;
        Object rawClients = server.get("clients");
        if (rawClients instanceof List) {
            for (Object item : (List<?>) rawClients) {
                if (!(item instanceof Map)) continue;
                Map<?, ?> entry = (Map<?, ?>) item;
                String name = stringValue(entry.get("name"));
                String credentialText = stringValue(entry.get("credentialFile"));
                Path serverCredential = safeRelativeFile(credentialText);
                if (serverCredential == null) continue;
                boolean match = !clientId.isEmpty() && clientId.equals(name);
                ensureCredentialPair(serverCredential, match ? clientCredential : null,
                        relativeRemotePath(credentialText), remote);
                if (match) paired = true;
            }
        }
        if (!paired && clientCredential != null) {
            ensureCredentialPair(clientCredential, null,
                    relativeRemotePath(stringValue(clientServer.get("credentialFile"))), remote);
        }
    }

    private void ensureCredentialPair(Path serverCredential, Path clientCredential, String remoteRel,
                                      SecretFetcher remote) throws LauncherException {
        String serverToken = readToken(serverCredential);
        String clientToken = clientCredential == null ? null : readToken(clientCredential);
        if (serverToken != null && clientToken == null && clientCredential != null) {
            writeToken(clientCredential, serverToken);
            return;
        }
        if (serverToken == null && clientToken != null) {
            writeToken(serverCredential, clientToken);
            return;
        }
        if (serverToken != null) return;
        if (remoteRel != null && remote.fetch(remoteRel, serverCredential)) {
            String fetched = readToken(serverCredential);
            if (fetched != null && clientCredential != null) {
                writeToken(clientCredential, fetched);
            }
            if (fetched != null) return;
        }
        String token = randomToken();
        writeToken(serverCredential, token);
        if (clientCredential != null) writeToken(clientCredential, token);
    }

    private static boolean hasFileContent(Path path) {
        try {
            return Files.isRegularFile(path) && Files.size(path) > 0;
        } catch (IOException error) {
            return false;
        }
    }

    private String readToken(Path path) {
        if (path == null || !Files.isRegularFile(path)) return null;
        try {
            if (Files.size(path) > 4096) return null;
            String value = Files.readString(path, StandardCharsets.UTF_8).strip();
            return value.isEmpty() ? null : value;
        } catch (IOException error) {
            return null;
        }
    }

    private void writeToken(Path path, String token) throws LauncherException {
        try {
            Files.createDirectories(path.getParent());
            Path temporary = path.resolveSibling(path.getFileName() + ".tmp");
            Files.writeString(temporary, token + "\n", StandardCharsets.UTF_8);
            try {
                Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicError) {
                Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException error) {
            throw new LauncherException(500, "credential_failed", "写入凭据文件失败：" + error.getMessage());
        }
    }

    private static String randomToken() {
        byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        StringBuilder hex = new StringBuilder(bytes.length * 2);
        for (byte value : bytes) hex.append(String.format("%02x", value & 0xff));
        return hex.toString();
    }

    private void generateIdentity(Path target) throws Exception {
        Files.createDirectories(target.getParent());
        Path keytool = Path.of(System.getProperty("java.home"), "bin", isWindows() ? "keytool.exe" : "keytool");
        Path temporary = workDir.resolve(".keytool-" + System.nanoTime() + ".p12");
        try {
            Process process = new ProcessBuilder(keytool.toString(),
                    "-genkeypair", "-alias", "tunnel", "-keyalg", "EC", "-groupname", "secp256r1",
                    "-dname", "CN=tunnel-ops", "-storetype", "PKCS12",
                    "-keystore", temporary.toString(),
                    "-storepass", "changeit", "-keypass", "changeit", "-noprompt")
                    .redirectErrorStream(true).start();
            String output;
            try (InputStream in = process.getInputStream()) {
                output = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            if (!process.waitFor(30, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new IOException("keytool 超时");
            }
            if (process.exitValue() != 0) {
                throw new IOException("keytool 失败：" + tail(output, 400));
            }
            char[] oldPassword = "changeit".toCharArray();
            KeyStore source = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(temporary)) {
                source.load(in, oldPassword);
            }
            Key key = source.getKey("tunnel", oldPassword);
            Certificate[] chain = source.getCertificateChain("tunnel");
            if (key == null || chain == null || chain.length == 0) {
                throw new IOException("keytool 未生成有效密钥");
            }
            KeyStore outputStore = KeyStore.getInstance("PKCS12");
            outputStore.load(null, null);
            outputStore.setKeyEntry("tunnel", key, new char[0], chain);
            try (OutputStream out = Files.newOutputStream(target)) {
                outputStore.store(out, new char[0]);
            }
        } finally {
            try { Files.deleteIfExists(temporary); } catch (IOException ignored) { }
        }
    }

    /** 从远端 <remoteDir>/config 读取已有身份/令牌；SSH 不可用时静默回退到本地生成。 */
    private final class SecretFetcher {
        private final Map<String, Object> ssh;
        private final Path keyFile;
        private final String host;
        private final int port;
        private final String user;
        private final String remoteDir;
        private int availability; // 0 未探测，1 可用，-1 不可用

        SecretFetcher(Map<String, Object> ssh) {
            this.ssh = ssh;
            this.keyFile = resolveLocal(stringValue(ssh.get("identityFile")));
            this.host = stringValue(ssh.get("host"));
            this.user = stringValue(ssh.get("user"));
            Number portValue = numberValue(ssh.get("port"));
            this.port = portValue == null ? 22 : portValue.intValue();
            String dir = stringValue(ssh.get("remoteDir"));
            while (dir.length() > 1 && dir.endsWith("/")) dir = dir.substring(0, dir.length() - 1);
            this.remoteDir = dir;
        }

        private boolean configured() {
            return keyFile != null && Files.isRegularFile(keyFile)
                    && !host.isEmpty() && !host.startsWith("-")
                    && host.chars().noneMatch(Character::isWhitespace)
                    && SAFE_USER.matcher(user).matches() && !user.startsWith("-")
                    && port >= 1 && port <= 65535
                    && SAFE_REMOTE_DIR.matcher(remoteDir).matches() && !"/".equals(remoteDir)
                    && !remoteDir.contains("..");
        }

        boolean fetch(String relative, Path target) {
            if (!configured() || availability < 0) return false;
            if (availability == 0) {
                try {
                    restrictPrivateKey(keyFile);
                    ExecResult probe = exec(sshPrefix(keyFile, port, user, host, "true"), 8);
                    availability = probe.exit == 0 ? 1 : -1;
                } catch (IOException | InterruptedException error) {
                    if (error instanceof InterruptedException) Thread.currentThread().interrupt();
                    availability = -1;
                }
            }
            if (availability != 1) return false;
            Path temporary = target.resolveSibling(target.getFileName() + ".fetch.tmp");
            try {
                Files.createDirectories(target.getParent());
                Files.deleteIfExists(temporary);
                List<String> command = new ArrayList<>();
                command.add("scp");
                command.add("-i");
                command.add(keyFile.toString());
                command.add("-P");
                command.add(String.valueOf(port));
                command.add("-o");
                command.add("BatchMode=yes");
                command.add("-o");
                command.add("StrictHostKeyChecking=accept-new");
                command.add("-o");
                command.add("ConnectTimeout=5");
                command.add(user + "@" + host + ":" + remoteDir + "/config/" + relative);
                command.add(temporary.toAbsolutePath().normalize().toString());
                ExecResult result = exec(command, 15);
                if (result.exit != 0 || !Files.isRegularFile(temporary) || Files.size(temporary) == 0) {
                    Files.deleteIfExists(temporary);
                    return false;
                }
                try {
                    Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING,
                            StandardCopyOption.ATOMIC_MOVE);
                } catch (IOException atomicError) {
                    Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
                }
                return true;
            } catch (IOException | InterruptedException error) {
                if (error instanceof InterruptedException) Thread.currentThread().interrupt();
                try { Files.deleteIfExists(temporary); } catch (IOException ignored) { }
                return false;
            }
        }
    }

    private void remember(Map<String, Object> form) throws LauncherException {
        try {
            Map<String, Object> copy = JSON.convertValue(form, new TypeReference<Map<String, Object>>() { });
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
                    new TypeReference<Map<String, Object>>() { });
        } catch (IOException | RuntimeException error) {
            return null;
        }
    }

    private void writeText(Path path, String text) throws LauncherException {
        try {
            Files.createDirectories(workDir);
            Path temporary = path.resolveSibling(path.getFileName() + ".tmp");
            Files.writeString(temporary, text, StandardCharsets.UTF_8);
            try {
                Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicError) {
                Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException error) {
            throw new LauncherException(500, "write_failed", "写入配置失败：" + error.getMessage());
        }
    }

    /* ---------------- local client process ---------------- */

    private void spawnLocal() throws LauncherException {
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
        List<String> command = new ArrayList<>();
        command.add(javaBin.toString());
        command.add("-Dfile.encoding=UTF-8");
        command.add("-Djava.io.tmpdir=" + tmp);
        command.add("-Dio.netty.native.workdir=" + tmp);
        command.add("-cp");
        command.add(String.join(File.pathSeparator, classpath));
        command.add("tunnel.quic.bootstrap.Main");
        command.add("client");
        command.add("client.yml");
        ProcessBuilder builder = new ProcessBuilder(command).directory(workDir.toFile()).redirectErrorStream(true);
        Process started;
        try {
            started = builder.start();
        } catch (IOException error) {
            throw new LauncherException(500, "spawn_failed", "启动本地客户端失败：" + error.getMessage());
        }
        BufferedWriter writer;
        try {
            writer = Files.newBufferedWriter(clientLogPath, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
            writer.write("--- start " + Instant.now() + " ---");
            writer.newLine();
            writer.flush();
        } catch (IOException error) {
            started.destroyForcibly();
            throw new LauncherException(500, "spawn_failed", "创建客户端日志失败：" + error.getMessage());
        }
        this.clientProcess = started;
        this.clientStartedAt = System.currentTimeMillis();
        this.clientExitCode = null;
        synchronized (this) {
            clientLogs.clear();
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
                    synchronized (OpsService.this) {
                        clientLogs.addLast(line);
                        while (clientLogs.size() > MAX_LOG_LINES) clientLogs.removeFirst();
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
                synchronized (OpsService.this) {
                    try {
                        clientExitCode = (long) started.exitValue();
                    } catch (IllegalThreadStateException ignored) {
                        // 仍在运行
                    }
                }
            }
        }, "ops-client-log");
        pump.setDaemon(true);
        pump.start();
    }

    private boolean localRunning() {
        return clientProcess != null && clientProcess.isAlive();
    }

    private Long currentLocalExit() {
        Process current = clientProcess;
        if (current == null || current.isAlive()) return null;
        try {
            return (long) current.exitValue();
        } catch (IllegalThreadStateException ignored) {
            return clientExitCode;
        }
    }

    private String localProcessState() {
        List<String> snapshot;
        synchronized (this) {
            snapshot = new ArrayList<>(clientLogs);
        }
        for (int i = snapshot.size() - 1; i >= 0; i--) {
            Matcher matcher = STATE_LINE.matcher(snapshot.get(i));
            if (matcher.find()) return matcher.group(1);
        }
        return null;
    }

    private void stopLocalProcess() {
        Process current = clientProcess;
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
            clientExitCode = (long) current.exitValue();
        } catch (IllegalThreadStateException ignored) {
            // 进程还没完全退出
        }
    }

    /* ---------------- remote deployment ---------------- */

    private void deployRemote(Map<String, Object> ssh, Map<String, Object> serverConfig) throws LauncherException {
        remoteState = "DEPLOYING";
        remoteError = null;
        remoteOutput = "";
        remoteUpdatedAt = System.currentTimeMillis();
        Path keyFile = resolveLocal(stringValue(ssh.get("identityFile")));
        if (keyFile == null || !Files.isRegularFile(keyFile)) {
            throw new LauncherException(400, "invalid_config", "SSH 私钥文件不存在");
        }
        restrictPrivateKey(keyFile);
        String host = stringValue(ssh.get("host"));
        int port = numberValue(ssh.get("port")) == null ? 22 : numberValue(ssh.get("port")).intValue();
        String user = stringValue(ssh.get("user"));
        String remoteDir = stringValue(ssh.get("remoteDir"));
        Path[] buildDirs = findBuildDirs();
        Path classesDir = buildDirs[0];
        Path libDir = buildDirs[1];

        List<String> configFiles = new ArrayList<>();
        String identity = stringValue(serverConfig.get("identityFile"));
        Path identityLocal = safeRelativeFile(identity);
        if (identityLocal == null || !Files.isRegularFile(identityLocal)) {
            throw new LauncherException(400, "invalid_config", "服务端身份文件不存在");
        }
        configFiles.add(identity.replaceFirst("^\\./", ""));
        Object rawClients = serverConfig.get("clients");
        if (rawClients instanceof Map) {
            for (Object value : ((Map<?, ?>) rawClients).values()) {
                if (!(value instanceof Map)) continue;
                String credential = stringValue(((Map<?, ?>) value).get("credentialFile"));
                Path local = safeRelativeFile(credential);
                if (local == null || !Files.isRegularFile(local)) {
                    throw new LauncherException(400, "invalid_config", "服务端凭据文件不存在：" + credential);
                }
                String rel = credential.replaceFirst("^\\./", "");
                if (!configFiles.contains(rel)) configFiles.add(rel);
            }
        }

        try {
            StringBuilder mkdir = new StringBuilder("mkdir -p ");
            mkdir.append(shellQuote(remoteDir + "/config")).append(' ')
                    .append(shellQuote(remoteDir + "/build")).append(' ')
                    .append(shellQuote(remoteDir + "/lib"));
            for (String rel : configFiles) {
                int slash = rel.lastIndexOf('/');
                String parent = slash < 0 ? remoteDir + "/config" : remoteDir + "/config/" + rel.substring(0, slash);
                if (!mkdir.toString().contains(shellQuote(parent))) {
                    mkdir.append(' ').append(shellQuote(parent));
                }
            }
            ExecResult mk = exec(sshPrefix(keyFile, port, user, host, mkdir.toString()), 30);
            if (mk.exit != 0) throw remoteFail("SSH 连接或创建远程目录失败", mk.output);

            ExecResult classesCopy = exec(scpArgs(keyFile, port, user, host, classesDir, remoteDir + "/build/", true), 180);
            if (classesCopy.exit != 0) throw remoteFail("上传 build/classes 失败", classesCopy.output);
            ExecResult libCopy = exec(scpArgs(keyFile, port, user, host, libDir, remoteDir + "/", true), 180);
            if (libCopy.exit != 0) throw remoteFail("上传 lib 失败", libCopy.output);

            ExecResult configCopy = exec(scpArgs(keyFile, port, user, host, serverConfigPath,
                    remoteDir + "/config/server.yml", false), 60);
            if (configCopy.exit != 0) throw remoteFail("上传 server.yml 失败", configCopy.output);
            for (String rel : configFiles) {
                Path local = safeRelativeFile("./" + rel);
                if (local == null) continue;
                ExecResult copy = exec(scpArgs(keyFile, port, user, host, local,
                        remoteDir + "/config/" + rel, false), 60);
                if (copy.exit != 0) throw remoteFail("上传 " + rel + " 失败", copy.output);
            }
            Path tunnelctl = workDir.resolve("tunnelctl.sh");
            writeText(tunnelctl, tunnelctlScript(stringValue(ssh.get("javaOptions"))));
            ExecResult scriptCopy = exec(scpArgs(keyFile, port, user, host, tunnelctl,
                    remoteDir + "/tunnelctl.sh", false), 60);
            if (scriptCopy.exit != 0) throw remoteFail("上传远端控制脚本失败", scriptCopy.output);

            String command = "cd " + shellQuote(remoteDir) + " || exit 1; "
                    + "chmod 600 config/server.yml 2>/dev/null || true; "
                    + "chmod 600 config/identity.p12 config/*.token 2>/dev/null || true; "
                    + "chmod +x tunnelctl.sh; sh ./tunnelctl.sh restart; "
                    + "i=0; while [ $i -lt 50 ]; do "
                    + "if [ -f server.pid ] && kill -0 \"$(cat server.pid)\" 2>/dev/null && grep -q '^server=LISTENING' server.log 2>/dev/null; then break; fi; "
                    + "sleep 0.2; i=$((i+1)); done; "
                    + "if [ -f server.pid ] && kill -0 \"$(cat server.pid)\" 2>/dev/null && grep -q '^server=LISTENING' server.log 2>/dev/null; then "
                    + "echo TUNNEL_REMOTE_RUNNING; else echo TUNNEL_REMOTE_FAILED; tail -n 40 server.log 2>/dev/null; exit 1; fi; "
                    + "tail -n 30 server.log 2>/dev/null";
            ExecResult output = exec(sshPrefix(keyFile, port, user, host, command), 90);
            if (output.exit != 0 || !output.output.contains("TUNNEL_REMOTE_RUNNING")) {
                throw remoteFail("远程服务端启动失败", output.output);
            }
            remoteState = "RUNNING";
            remoteOutput = output.output;
            remoteUpdatedAt = System.currentTimeMillis();
        } catch (LauncherException error) {
            throw error;
        } catch (IOException | InterruptedException error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            throw remoteFail("远程部署失败：" + error.getMessage(), "");
        }
    }

    private LauncherException remoteFail(String message, String output) {
        remoteOutput = output == null ? "" : output;
        String detail = tail(remoteOutput, 1200);
        String full = detail.isBlank() ? message : message + "：" + detail;
        List<Map<String, String>> errors = new ArrayList<>();
        Map<String, String> item = new LinkedHashMap<>();
        item.put("field", "ssh");
        item.put("message", message);
        errors.add(item);
        return new LauncherException(502, "remote_failed", full, errors);
    }

    private void stopRemote() {
        Map<String, Object> ssh = savedState == null ? Map.of() : mapOf(savedState.get("ssh"));
        String host = stringValue(ssh.get("host"));
        String user = stringValue(ssh.get("user"));
        String remoteDir = stringValue(ssh.get("remoteDir"));
        Path keyFile = resolveLocal(stringValue(ssh.get("identityFile")));
        if (host.isEmpty() || user.isEmpty() || remoteDir.isEmpty() || keyFile == null
                || !Files.isRegularFile(keyFile)) {
            if ("RUNNING".equals(remoteState)) remoteState = "UNKNOWN";
            return;
        }
        int port = numberValue(ssh.get("port")) == null ? 22 : numberValue(ssh.get("port")).intValue();
        restrictPrivateKey(keyFile);
        try {
            ExecResult stopped = exec(sshPrefix(keyFile, port, user, host,
                    "cd " + shellQuote(remoteDir) + " 2>/dev/null && "
                            + "[ -f tunnelctl.sh ] && sh ./tunnelctl.sh stop || echo not-running"), 30);
            remoteOutput = stopped.output == null ? "" : stopped.output;
            if (stopped.exit == 0) {
                remoteState = "STOPPED";
                remoteError = null;
            } else {
                remoteState = "UNKNOWN";
                remoteError = "停止远程服务端失败：SSH 退出码 " + stopped.exit;
            }
            remoteUpdatedAt = System.currentTimeMillis();
        } catch (IOException | InterruptedException error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            remoteState = "UNKNOWN";
            remoteError = "停止远程服务端失败：" + error.getMessage();
            remoteUpdatedAt = System.currentTimeMillis();
        }
    }

    private Path[] findBuildDirs() throws LauncherException {
        Path classes = null;
        Path lib = null;
        for (String entry : System.getProperty("java.class.path", "").split(Pattern.quote(File.pathSeparator))) {
            if (entry.isEmpty()) continue;
            if (entry.endsWith("*")) {
                Path parent = Path.of(entry.substring(0, entry.length() - 1));
                if (Files.isDirectory(parent) && containsJar(parent)) {
                    lib = parent.toAbsolutePath().normalize();
                }
                continue;
            }
            Path path = Path.of(entry);
            if (Files.isDirectory(path) && Files.isRegularFile(path.resolve("tunnel/quic/bootstrap/Main.class"))) {
                classes = path.toAbsolutePath().normalize();
            }
            if (Files.isRegularFile(path) && entry.toLowerCase(Locale.ROOT).endsWith(".jar")
                    && path.getParent() != null && containsJar(path.getParent())) {
                if (lib == null) lib = path.getParent().toAbsolutePath().normalize();
            }
        }
        Path userDir = Path.of(System.getProperty("user.dir", ".")).toAbsolutePath().normalize();
        if (classes == null) {
            Path candidate = userDir.resolve("build/classes");
            if (Files.isRegularFile(candidate.resolve("tunnel/quic/bootstrap/Main.class"))) classes = candidate;
        }
        if (lib == null) {
            Path candidate = userDir.resolve("lib");
            if (Files.isDirectory(candidate) && containsJar(candidate)) lib = candidate;
        }
        if (classes == null || lib == null) {
            throw new LauncherException(500, "build_missing", "未找到 build/classes 或 lib，请先执行 scripts/build.ps1");
        }
        return new Path[]{classes, lib};
    }

    private static boolean containsJar(Path dir) {
        try (java.util.stream.Stream<Path> files = Files.list(dir)) {
            return files.anyMatch(path -> path.getFileName().toString().endsWith(".jar"));
        } catch (IOException error) {
            return false;
        }
    }

    private List<String> sshPrefix(Path keyFile, int port, String user, String host, String command) {
        List<String> commandLine = new ArrayList<>();
        commandLine.add("ssh");
        commandLine.add("-i");
        commandLine.add(keyFile.toString());
        commandLine.add("-p");
        commandLine.add(String.valueOf(port));
        commandLine.add("-o");
        commandLine.add("BatchMode=yes");
        commandLine.add("-o");
        commandLine.add("StrictHostKeyChecking=accept-new");
        commandLine.add("-o");
        commandLine.add("ConnectTimeout=10");
        commandLine.add(user + "@" + host);
        commandLine.add(command);
        return commandLine;
    }

    private List<String> scpArgs(Path keyFile, int port, String user, String host, Path local, String remote,
                                 boolean recursive) {
        List<String> command = new ArrayList<>();
        command.add("scp");
        if (recursive) command.add("-r");
        command.add("-i");
        command.add(keyFile.toString());
        command.add("-P");
        command.add(String.valueOf(port));
        command.add("-o");
        command.add("BatchMode=yes");
        command.add("-o");
        command.add("StrictHostKeyChecking=accept-new");
        command.add("-o");
        command.add("ConnectTimeout=10");
        command.add(local.toAbsolutePath().normalize().toString());
        command.add(user + "@" + host + ":" + remote);
        return command;
    }

    private static final class ExecResult {
        final int exit;
        final String output;

        ExecResult(int exit, String output) {
            this.exit = exit;
            this.output = output;
        }
    }

    private ExecResult exec(List<String> command, long timeoutSeconds) throws IOException, InterruptedException {
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
        Process process = builder.start();
        StringBuilder output = new StringBuilder();
        Thread reader = new Thread(() -> {
            try (BufferedReader in = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = in.readLine()) != null) {
                    if (output.length() < 64 * 1024) {
                        output.append(line).append('\n');
                    }
                }
            } catch (IOException ignored) {
                // 进程结束
            }
        }, "ops-exec-reader");
        reader.setDaemon(true);
        reader.start();
        boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS);
        if (!finished) {
            process.destroyForcibly();
            process.waitFor(2, TimeUnit.SECONDS);
            reader.join(2000);
            return new ExecResult(124, "command timed out after " + timeoutSeconds + "s\n" + output);
        }
        reader.join(2000);
        return new ExecResult(process.exitValue(), output.toString());
    }

    private String tunnelctlScript(String javaOptions) {
        List<String> tokens = new ArrayList<>();
        if (javaOptions != null && !javaOptions.isBlank()) {
            for (String token : javaOptions.trim().split("\\s+")) {
                if (!token.isEmpty()) tokens.add(shellQuote(token));
            }
        }
        String opts = String.join(" ", tokens);
        if (!opts.isEmpty()) opts += " ";
        return "#!/bin/sh\n"
                + "set -eu\n"
                + "DIR=\"$(CDPATH= cd -- \"$(dirname -- \"$0\")\" && pwd)\"\n"
                + "PIDFILE=\"$DIR/server.pid\"\n"
                + "LOG=\"$DIR/server.log\"\n"
                + "JAVA_BIN=\"${JAVA_BIN:-java}\"\n"
                + "start() {\n"
                + "  if [ -f \"$PIDFILE\" ] && kill -0 \"$(cat \"$PIDFILE\")\" 2>/dev/null; then\n"
                + "    echo \"already-running pid=$(cat \"$PIDFILE\")\"\n"
                + "    return 0\n"
                + "  fi\n"
                + "  cd \"$DIR\"\n"
                + "  nohup \"$JAVA_BIN\" " + opts + "-Dfile.encoding=UTF-8 -cp 'build/classes:lib/*' tunnel.quic.bootstrap.Main server config/server.yml > \"$LOG\" 2>&1 &\n"
                + "  echo $! > \"$PIDFILE\"\n"
                + "  echo \"started pid=$!\"\n"
                + "}\n"
                + "stop() {\n"
                + "  if [ -f \"$PIDFILE\" ]; then\n"
                + "    PID=\"$(cat \"$PIDFILE\")\"\n"
                + "    if kill -0 \"$PID\" 2>/dev/null; then\n"
                + "      kill \"$PID\"\n"
                + "      while kill -0 \"$PID\" 2>/dev/null; do sleep 0.2; done\n"
                + "    fi\n"
                + "    rm -f \"$PIDFILE\"\n"
                + "    echo \"stopped\"\n"
                + "  else\n"
                + "    echo \"not-running\"\n"
                + "  fi\n"
                + "}\n"
                + "case \"${1:-}\" in\n"
                + "  start) start ;;\n"
                + "  stop) stop ;;\n"
                + "  restart) stop; start ;;\n"
                + "  status) if [ -f \"$PIDFILE\" ] && kill -0 \"$(cat \"$PIDFILE\")\" 2>/dev/null; then echo \"running pid=$(cat \"$PIDFILE\")\"; else echo \"stopped\"; fi ;;\n"
                + "  log) tail -n 100 \"$LOG\" 2>/dev/null || true ;;\n"
                + "  *) echo \"usage: $0 start|stop|restart|status|log\" >&2; exit 2 ;;\n"
                + "esac\n";
    }

    @Override
    public synchronized void close() {
        stopLocalProcess();
    }

    /* ---------------- helpers ---------------- */

    private Path resolveLocal(String value) {
        if (value == null || value.isBlank()) return null;
        try {
            Path path = Path.of(value.strip());
            return (path.isAbsolute() ? path : workDir.resolve(path)).normalize();
        } catch (RuntimeException error) {
            return null;
        }
    }

    /**
     * Windows 上 OpenSSH 会拒绝权限过宽的私钥文件（UNPROTECTED PRIVATE KEY FILE）。
     * 自动把 ACL 收紧为仅当前用户可访问；Linux/macOS 上设为 600。
     */
    private void restrictPrivateKey(Path keyFile) {
        if (keyFile == null || !Files.isRegularFile(keyFile)) return;
        if (isWindows()) {
            String user = windowsUserName();
            if (user.isEmpty()) return;
            try {
                Process process = new ProcessBuilder("icacls",
                        keyFile.toAbsolutePath().normalize().toString(),
                        "/inheritance:r", "/grant:r", user + ":F")
                        .redirectErrorStream(true).start();
                try (InputStream in = process.getInputStream()) {
                    while (in.read() >= 0) {
                        // 读取输出，避免子进程阻塞
                    }
                }
                if (!process.waitFor(10, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                }
            } catch (IOException | InterruptedException error) {
                if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            }
        } else {
            try {
                Files.setPosixFilePermissions(keyFile, PosixFilePermissions.fromString("rw-------"));
            } catch (IOException | UnsupportedOperationException ignored) {
                // 文件系统不支持 POSIX 权限时忽略
            }
        }
    }

    private static String windowsUserName() {
        try {
            Process process = new ProcessBuilder("whoami").redirectErrorStream(true).start();
            String output;
            try (InputStream in = process.getInputStream()) {
                output = new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
            }
            if (process.waitFor(5, TimeUnit.SECONDS)) {
                if (process.exitValue() == 0 && !output.isEmpty()
                        && output.indexOf('\n') < 0 && output.indexOf('\r') < 0) {
                    return output;
                }
            } else {
                process.destroyForcibly();
            }
        } catch (IOException | InterruptedException error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
        }
        String name = System.getenv("USERNAME");
        if (name == null || name.isBlank()) name = System.getProperty("user.name", "");
        return name;
    }

    private Path safeRelativeFile(String value) {
        if (value == null || value.isBlank()) return null;
        String text = value.strip();
        if (text.startsWith("/") || text.startsWith("\\") || text.contains("\\")
                || !SAFE_RELATIVE_FILE.matcher(text).matches()) return null;
        Path path = workDir.resolve(text).normalize();
        return path.startsWith(workDir) && !path.equals(workDir) ? path : null;
    }

    private static String relativeRemotePath(String value) {
        if (value == null) return null;
        String rel = value.strip();
        while (rel.startsWith("./")) rel = rel.substring(2);
        if (rel.isEmpty() || rel.startsWith("/") || rel.contains("\\")
                || !SAFE_RELATIVE_FILE.matcher(rel).matches()) return null;
        for (String part : rel.split("/")) {
            if (part.isEmpty() || ".".equals(part) || "..".equals(part)) return null;
        }
        return rel;
    }

    private static String rootMessage(Throwable error) {
        Throwable cursor = error;
        while (cursor.getCause() != null && cursor.getCause() != cursor) cursor = cursor.getCause();
        String message = cursor.getMessage();
        return message == null || message.isBlank() ? cursor.getClass().getSimpleName() : message;
    }

    private static String shellQuote(String value) {
        return "'" + value.replace("'", "'\"'\"'") + "'";
    }

    private static String tail(String text, int max) {
        if (text == null) return "";
        String trimmed = text.strip();
        if (trimmed.length() <= max) return trimmed;
        return trimmed.substring(trimmed.length() - max);
    }

    private static void appendPrefixed(List<Map<String, String>> target, String prefix,
                                       List<Map<String, String>> source) {
        if (source == null) return;
        for (Map<String, String> item : source) {
            addError(target, prefix + String.valueOf(item.get("field")), item.get("message"));
        }
    }

    private static void addError(List<Map<String, String>> errors, String field, String message) {
        Map<String, String> item = new LinkedHashMap<>();
        item.put("field", field);
        item.put("message", message);
        errors.add(item);
    }

    private static String requiredText(Object raw, String field, String label, List<Map<String, String>> errors) {
        if (!(raw instanceof String) || ((String) raw).isBlank()) {
            addError(errors, field, label + "必填");
            return "";
        }
        return ((String) raw).strip();
    }

    private static String optionalText(Object raw, String fallback) {
        if (!(raw instanceof String)) return fallback;
        String text = ((String) raw).strip();
        return text.isEmpty() ? fallback : text;
    }

    private int integerValue(Object raw, int fallback, String field, String label, int min, int max,
                             List<Map<String, String>> errors) {
        if (raw == null || (raw instanceof String && ((String) raw).isBlank())) return fallback;
        int value;
        try {
            if (raw instanceof Number) {
                double number = ((Number) raw).doubleValue();
                if (number != Math.rint(number)) throw new NumberFormatException();
                value = ((Number) raw).intValue();
            } else {
                value = Integer.parseInt(String.valueOf(raw).strip());
            }
        } catch (RuntimeException error) {
            addError(errors, field, label + "必须是整数");
            return fallback;
        }
        if (value < min || value > max) {
            addError(errors, field, label + "需在 " + min + "–" + max + " 之间");
            return fallback;
        }
        return value;
    }

    private static Map<String, Object> mapOf(Object value) {
        if (!(value instanceof Map)) return Map.of();
        @SuppressWarnings("unchecked")
        Map<String, Object> map = (Map<String, Object>) value;
        return map;
    }

    private static String stringValue(Object value) {
        return value instanceof String ? ((String) value).strip() : "";
    }

    private static Number numberValue(Object value) {
        if (value instanceof Number) return (Number) value;
        if (value instanceof String) {
            try {
                return Integer.parseInt(((String) value).strip());
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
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

    private static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
    }
}
