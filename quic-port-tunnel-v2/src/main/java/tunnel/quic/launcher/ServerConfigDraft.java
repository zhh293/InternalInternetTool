package tunnel.quic.launcher;

import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;
import tunnel.quic.protocol.MappingSpec;
import tunnel.quic.transport.quic.Tls;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 服务端配置表单元数据、默认值、校验与 YAML 生成。
 * 字段、默认值与范围与 {@link tunnel.quic.bootstrap.Settings} 保持一致。
 */
public final class ServerConfigDraft {
    private static final List<Map<String, Object>> GROUPS = new ArrayList<>();
    private static final List<Map<String, Object>> FIELDS = new ArrayList<>();
    private static final List<Map<String, Object>> CLIENT_FIELDS = new ArrayList<>();
    private static final Map<String, Object> CLIENT_DEFAULT = new LinkedHashMap<>();

    static {
        group("basic", "基础", "传输方式与全局选项。");
        group("server", "服务端监听", "监听地址、绑定地址与服务端身份文件（PKCS#12）。");
        group("clients", "客户端授权", "至少授权 1 个 clientId；凭据文件内容需与对应客户端一致，端口支持单端口或 start-end 范围。");
        group("limits", "limits · 性能与限制", "所有 limits 项均可省略并使用默认值；服务端会解析全部字段。");
        group("filters", "filters · 过滤器", "责任链过滤器配置；当前内置仅 log。留空则禁用过滤器。");
        group("panel", "panel · 服务端观测面板", "启动服务端后附加的只读 Observatory 面板；可整体关闭。");

        addField("transport", "basic", "传输协议", "select", false, "quic", null, null, null,
                null, "quic（默认，基于 UDP）或 tcp（TLS 长连接）；必须与客户端配置一致。",
                options("quic", "QUIC（默认）", "tcp", "TCP / TLS"), null, null);
        addField("listen", "server", "服务端监听地址", "text", true, "0.0.0.0:7443", null, null, null,
                "0.0.0.0:7443", "公网监听地址，格式 host:port。", null, null, null);
        addField("bindAddress", "server", "公网端口绑定地址", "text", true, "0.0.0.0", null, null, null,
                "0.0.0.0", "访客端口与映射端口的绑定地址；通常为 0.0.0.0。", null, null, null);
        addField("identityFile", "server", "服务端身份文件", "path", true, "./identity.p12",
                null, null, null, "./identity.p12",
                "PKCS#12 身份文件（含私钥与证书，别名 tunnel）；客户端用其导出的 server-public.pem 固定公钥。",
                null, "identity", null);

        clientField("name", "clientId", "text", true, "",
                "客户端标识，允许字母、数字、下划线和短横线，1–64 字符且唯一。");
        clientField("credentialFile", "凭据文件", "path", true, "./client.token",
                "登录凭据文件，内容需与客户端 credentialFile 一致。");
        clientField("protocols", "授权协议", "text", true, "tcp",
                "逗号或空格分隔，仅允许 tcp、udp。");
        clientField("ports", "授权端口", "text", true, "",
                "逗号或空格分隔的端口或范围，例如 7777, 18080, 9000-9010。");
        CLIENT_DEFAULT.put("name", "");
        CLIENT_DEFAULT.put("credentialFile", "./client.token");
        CLIENT_DEFAULT.put("protocols", "tcp");
        CLIENT_DEFAULT.put("ports", "");

        addField("limits.mappings", "limits", "最大映射数量", "number", false, 128, 1, 500, "条",
                null, "每个客户端允许的映射条数上限。", null, null, null);
        addField("limits.tcp", "limits", "每连接 TCP 活动流上限", "number", false, 64, 1, 512, "条",
                null, "每条连接同时活动的 TCP 流转发上限。", null, null, null);
        addField("limits.udp", "limits", "每连接 UDP 关联上限", "number", false, 64, 1, 512, "条",
                null, "每条连接同时活动的 UDP 访客关联上限。", null, null, null);
        addField("limits.opening", "limits", "每连接建连中流上限", "number", false, 32, 1, 1024, "条",
                null, "正在建立但尚未 READY 的流数量上限。", null, null, null);
        addField("limits.maxClients", "limits", "最大客户端会话数", "number", false, 32, 1, 256, "条",
                null, "服务端允许的活动会话总数上限。", null, null, null);
        addField("limits.sessionsPerClient", "limits", "每 clientId 会话数", "number", false, 1, 1, 64, "条",
                null, "同一 clientId 的活动连接数，需与客户端 connections 对齐。", null, null, null);
        addField("limits.ioThreads", "limits", "IO 线程数", "number", false, 0, 0, 64, "线程",
                null, "QUIC 服务端监听 EventLoop 数量；0 表示自动（至少 1）。", null, null, null);
        addField("limits.loginMillis", "limits", "登录/连接超时", "number", false, 5000, 100, 60000, "ms",
                null, "连接建立与登录/注册握手超时。", null, null, null);
        addField("limits.openMillis", "limits", "开流/建连超时", "number", false, 5000, 100, 60000, "ms",
                null, "访客开流超时；TCP/TLS 模式下也作为本地目标连接超时。", null, null, null);
        addField("limits.heartbeatMillis", "limits", "心跳间隔", "number", false, 2000, 100, 60000, "ms",
                null, "空闲时发送 PING 的间隔。", null, null, null);
        addField("limits.deadMillis", "limits", "失联判定超时", "number", false, 8000, 1, 180000, "ms",
                null, "必须大于 heartbeatMillis 且不超过 180000。", null, null, null);
        addField("limits.udpIdleMillis", "limits", "UDP 关联空闲超时", "number", false, 30000, 100, 3600000, "ms",
                null, "UDP 访客关联闲置多久后回收。", null, null, null);
        addField("limits.drainMillis", "limits", "排空超时", "number", false, 5000, 100, 60000, "ms",
                null, "优雅关闭时等待在途流结束的期限。", null, null, null);
        addField("limits.tcpBudget", "limits", "TCP 会话背压预算", "number", false, 16777216, 65536, 1073741824, "字节",
                null, "每条连接所有 TCP 流共享的在途字节上限，默认 16 MiB。", null, null, null);
        addField("limits.tcpChunk", "limits", "TCP 批次基数", "number", false, 16384, 1024, 65536, "字节",
                null, "手动读循环的批次基数，实际批量为 4×tcpChunk。", null, null, null);
        addField("limits.maxDatagram", "limits", "单个 UDP 载荷上限", "number", false, 1350, 1200, 65527, "字节",
                null, "须与客户端一致，并小于路径 MTU；WAN 默认 1350。", null, null, null);
        addField("limits.udpAssociationPackets", "limits", "单关联在途包数", "number", false, 8, 1, 1024, "包",
                null, "单个 UDP 关联允许的在途包数量。", null, null, null);
        addField("limits.udpAssociationBytes", "limits", "单关联在途字节", "number", false, 8 * 1360, 1350, 8 * 1024 * 1024, "字节",
                null, "单个 UDP 关联允许的在途字节数。", null, null, null);
        addField("limits.udpSessionPackets", "limits", "会话 UDP 在途包数", "number", false, 128, 1, 65536, "包",
                null, "每条连接所有 UDP 关联共享的在途包数量。", null, null, null);
        addField("limits.udpSessionBytes", "limits", "会话 UDP 在途字节", "number", false, 128 * 1360, 1350, 256 * 1024 * 1024, "字节",
                null, "每条连接所有 UDP 关联共享的在途字节数。", null, null, null);
        addField("limits.datagramQueue", "limits", "QUIC DATAGRAM 发送队列", "number", false, 32, 1, 4096, "包",
                null, "QUIC 数据报发送队列长度。", null, null, null);
        addField("limits.datagram", "limits", "启用 UDP DATAGRAM", "checkbox", false, true, null, null, null,
                null, "是否协商 QUIC DATAGRAM 扩展；需要与客户端一致。", null, null, null);

        addField("filters.log", "filters", "log 过滤器顺序", "number", false, 10, null, null, null,
                "10", "仅内置 log 过滤器；填写整数即启用并按值排序（越小越先），留空则禁用。", null, null, null);

        addField("panel.enabled", "panel", "启用服务端观测面板", "checkbox", false, true, null, null, null,
                null, "启动服务端后同时开启只读 Observatory 面板。", null, null, null);
        addField("panel.listen", "panel", "观测面板监听地址", "text", false, "127.0.0.1:9090", null, null, null,
                "127.0.0.1:9090", "http://host:port；默认仅本机回环，注意不要与映射公网端口冲突。",
                null, null, "启用时必填");
        addField("panel.tokenFile", "panel", "面板访问令牌文件", "path", false, "", null, null, null,
                "./panel.token", "可选；面板监听非回环地址时必填。内容为访问令牌，页面用 ?token=<令牌> 打开。",
                null, "panelToken", "非回环监听时必填");
        addField("panel.refreshMillis", "panel", "面板刷新间隔", "number", false, 1000, 250, 60000, "ms",
                null, "服务端面板采样与 SSE 推送周期。", null, null, "启用时必填");
    }

    private ServerConfigDraft() {
    }

    private static void group(String id, String title, String description) {
        Map<String, Object> group = new LinkedHashMap<>();
        group.put("id", id);
        group.put("title", title);
        group.put("description", description);
        GROUPS.add(group);
    }

    private static Map<String, Object> options(String... pairs) {
        List<Map<String, Object>> list = new ArrayList<>();
        for (int i = 0; i + 1 < pairs.length; i += 2) {
            Map<String, Object> option = new LinkedHashMap<>();
            option.put("value", pairs[i]);
            option.put("label", pairs[i + 1]);
            list.add(option);
        }
        Map<String, Object> wrapper = new LinkedHashMap<>();
        wrapper.put("options", list);
        return wrapper;
    }

    private static void addField(String path, String group, String label, String type, boolean required,
                                 Object defaultValue, Integer min, Integer max, String unit,
                                 String placeholder, String help, Map<String, Object> options,
                                 String importKind, String requiredLabel) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("path", path);
        field.put("group", group);
        field.put("label", label);
        field.put("type", type);
        field.put("required", required);
        field.put("default", defaultValue);
        if (min != null) field.put("min", min);
        if (max != null) field.put("max", max);
        if (unit != null) field.put("unit", unit);
        if (placeholder != null) field.put("placeholder", placeholder);
        field.put("help", help);
        if (options != null) field.put("options", options.get("options"));
        if (importKind != null) field.put("importKind", importKind);
        if (requiredLabel != null) field.put("requiredLabel", requiredLabel);
        FIELDS.add(field);
    }

    private static void clientField(String path, String label, String type, boolean required,
                                    Object defaultValue, String help) {
        Map<String, Object> field = new LinkedHashMap<>();
        field.put("path", path);
        field.put("label", label);
        field.put("type", type);
        field.put("required", required);
        field.put("default", defaultValue);
        field.put("help", help);
        if ("credentialFile".equals(path)) field.put("importKind", "credential");
        CLIENT_FIELDS.add(field);
    }

    /** 面板表单元数据：分组、字段、客户端授权子字段与默认值。 */
    public static Map<String, Object> schema() {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("role", "server");
        root.put("groups", GROUPS);
        root.put("fields", FIELDS);
        Map<String, Object> clients = new LinkedHashMap<>();
        clients.put("min", 1);
        clients.put("fields", CLIENT_FIELDS);
        clients.put("default", CLIENT_DEFAULT);
        root.put("clients", clients);
        root.put("defaults", defaults());
        return root;
    }

    /** 所有服务端配置项的默认值（clients 默认带一条空授权）。 */
    public static Map<String, Object> defaults() {
        Map<String, Object> root = new LinkedHashMap<>();
        for (Map<String, Object> field : FIELDS) {
            putPath(root, (String) field.get("path"), field.get("default"));
        }
        Map<String, Object> client = new LinkedHashMap<>();
        for (Map<String, Object> field : CLIENT_FIELDS) {
            client.put((String) field.get("path"), field.get("default"));
        }
        root.put("clients", new ArrayList<>(List.of(client)));
        return root;
    }

    @SuppressWarnings("unchecked")
    private static void putPath(Map<String, Object> root, String path, Object value) {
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

    public static final class Result {
        public final Map<String, Object> config;
        public final List<Map<String, String>> errors;

        Result(Map<String, Object> config, List<Map<String, String>> errors) {
            this.config = config;
            this.errors = errors;
        }

        public boolean ok() {
            return errors.isEmpty();
        }
    }

    /** 校验并归一化表单，返回可直接写入 server.yml 的配置映射。 */
    public static Result validate(Map<String, Object> input, Path workDir) {
        List<Map<String, String>> errors = new ArrayList<>();
        Map<String, Object> root = input == null ? Map.of() : input;
        Map<String, Object> limitsIn = mapOf(root.get("limits"));
        Map<String, Object> filtersIn = mapOf(root.get("filters"));
        Map<String, Object> panelIn = mapOf(root.get("panel"));

        String transportRaw = optionalText(root.get("transport"), "quic");
        String transport = transportRaw.toLowerCase(Locale.ROOT);
        if (!transport.equals("quic") && !transport.equals("tcp")) {
            error(errors, "transport", "只能是 quic 或 tcp");
            transport = "quic";
        }

        String listen = requiredText(root.get("listen"), "listen", "服务端监听地址", errors);
        if (!listen.isEmpty() && !validAddress(listen)) {
            error(errors, "listen", "格式应为 host:port，端口范围 1–65535");
        }
        String bindAddress = requiredText(root.get("bindAddress"), "bindAddress", "绑定地址", errors);
        if (!bindAddress.isEmpty()) {
            try {
                InetAddress.getByName(bindAddress);
            } catch (UnknownHostException error) {
                error(errors, "bindAddress", "无法解析绑定地址");
            }
        }
        String identityFile = requiredText(root.get("identityFile"), "identityFile", "服务端身份文件", errors);
        if (!identityFile.isEmpty()) {
            Path resolved = resolve(workDir, identityFile);
            if (!Files.isRegularFile(resolved)) {
                error(errors, "identityFile", "文件不存在或不是普通文件：" + resolved);
            } else {
                try {
                    if (Files.size(resolved) > 4 * 1024 * 1024) {
                        error(errors, "identityFile", "身份文件过大（上限 4 MiB）");
                    } else {
                        Tls.publicKeyPem(resolved);
                    }
                } catch (Exception error) {
                    error(errors, "identityFile", "无法读取 PKCS#12 身份文件：" + error.getMessage());
                }
            }
        }

        Map<String, Object> limits = new LinkedHashMap<>();
        Integer heartbeat = null;
        Integer dead = null;
        for (Map<String, Object> field : FIELDS) {
            String path = (String) field.get("path");
            if (!path.startsWith("limits.")) continue;
            String key = path.substring("limits.".length());
            if ("checkbox".equals(field.get("type"))) {
                boolean value = bool(limitsIn.get(key), path, (Boolean) field.get("default"), errors);
                limits.put(key, value);
            } else {
                Integer value = integer(limitsIn.get(key), path, (String) field.get("label"), false,
                        (Integer) field.get("default"), (Integer) field.get("min"), (Integer) field.get("max"), null, errors);
                limits.put(key, value);
                if ("limits.heartbeatMillis".equals(path)) heartbeat = value;
                if ("limits.deadMillis".equals(path)) dead = value;
            }
        }
        if (heartbeat != null && dead != null && dead <= heartbeat) {
            error(errors, "limits.deadMillis", "必须大于 heartbeatMillis（当前 " + heartbeat + "）");
        }

        Map<String, Object> clients = new LinkedHashMap<>();
        Object rawClients = root.get("clients");
        if (!(rawClients instanceof List) || ((List<?>) rawClients).isEmpty()) {
            error(errors, "clients", "至少配置 1 个客户端授权");
        } else {
            List<?> list = (List<?>) rawClients;
            Set<String> names = new HashSet<>();
            for (int index = 0; index < list.size(); index++) {
                Map<String, Object> item = mapOf(list.get(index));
                String prefix = "clients[" + index + "].";
                String name = requiredText(item.get("name"), prefix + "name", "clientId", errors);
                if (!name.isEmpty()) {
                    if (!MappingSpec.validIdentifier(name)) {
                        error(errors, prefix + "name", "仅允许字母、数字、下划线和短横线，1–64 字符");
                    }
                    if (!names.add(name)) {
                        error(errors, prefix + "name", "clientId 重复：" + name);
                    }
                }
                String credentialFile = requiredText(item.get("credentialFile"), prefix + "credentialFile",
                        "凭据文件", errors);
                if (!credentialFile.isEmpty()) {
                    Path resolved = resolve(workDir, credentialFile);
                    if (!Files.isRegularFile(resolved)) {
                        error(errors, prefix + "credentialFile", "文件不存在或不是普通文件：" + resolved);
                    } else {
                        try {
                            if (Files.size(resolved) > 4096) {
                                error(errors, prefix + "credentialFile", "凭据文件过大（上限 4 KiB）");
                            } else {
                                String token = Files.readString(resolved, StandardCharsets.UTF_8).strip();
                                if (token.isEmpty() || token.length() > 4096) {
                                    error(errors, prefix + "credentialFile", "凭据文件内容为空或过长");
                                }
                            }
                        } catch (IOException error) {
                            error(errors, prefix + "credentialFile", "无法读取凭据文件");
                        }
                    }
                }
                List<String> protocols = parseProtocols(item.get("protocols"), prefix + "protocols", errors);
                List<Object> ports = parsePorts(item.get("ports"), prefix + "ports", errors);
                if (!name.isEmpty()) {
                    Map<String, Object> clean = new LinkedHashMap<>();
                    clean.put("credentialFile", credentialFile);
                    clean.put("protocols", protocols);
                    clean.put("ports", ports);
                    clients.put(name, clean);
                }
            }
        }

        Map<String, Object> filters = new LinkedHashMap<>();
        Object rawLog = filtersIn.get("log");
        if (rawLog != null && !(rawLog instanceof String && ((String) rawLog).isBlank())) {
            Integer order = integer(rawLog, "filters.log", "log 过滤器顺序", false, null,
                    -2147483647, 2147483647, null, errors);
            if (order != null) filters.put("log", order);
        }

        boolean panelEnabled = bool(panelIn.get("enabled"), "panel.enabled", true, errors);
        Map<String, Object> panel = null;
        if (panelEnabled) {
            panel = new LinkedHashMap<>();
            String panelListen = requiredText(panelIn.get("listen"), "panel.listen", "观测面板监听地址", errors);
            boolean listenValid = false;
            if (!panelListen.isEmpty()) {
                listenValid = validAddress(panelListen);
                if (!listenValid) {
                    error(errors, "panel.listen", "格式应为 host:port，端口范围 1–65535");
                }
            }
            panel.put("listen", panelListen);
            String tokenFile = optionalText(panelIn.get("tokenFile"), "");
            boolean tokenOk = false;
            if (!tokenFile.isEmpty()) {
                Path resolved = resolve(workDir, tokenFile);
                if (!Files.isRegularFile(resolved)) {
                    error(errors, "panel.tokenFile", "令牌文件不存在或不是普通文件：" + resolved);
                } else {
                    try {
                        if (Files.size(resolved) > 4096) {
                            error(errors, "panel.tokenFile", "令牌文件过大（上限 4 KiB）");
                        } else {
                            String token = Files.readString(resolved, StandardCharsets.UTF_8).strip();
                            if (token.isEmpty() || token.length() > 4096) {
                                error(errors, "panel.tokenFile", "令牌文件内容为空或过长");
                            } else {
                                tokenOk = true;
                            }
                        }
                    } catch (IOException error) {
                        error(errors, "panel.tokenFile", "无法读取令牌文件");
                    }
                }
            }
            if (listenValid) {
                boolean loopback;
                try {
                    loopback = InetAddress.getByName(hostOf(panelListen)).isLoopbackAddress();
                } catch (UnknownHostException error) {
                    loopback = false;
                    error(errors, "panel.listen", "无法解析监听主机");
                }
                if (!loopback) {
                    if (tokenFile.isEmpty()) {
                        error(errors, "panel.tokenFile", "监听非回环地址时必须提供令牌文件");
                    } else if (!tokenOk && !hasError(errors, "panel.tokenFile")) {
                        error(errors, "panel.tokenFile", "令牌文件无效");
                    }
                }
            }
            if (!tokenFile.isEmpty()) panel.put("tokenFile", tokenFile);
            Integer refresh = integer(panelIn.get("refreshMillis"), "panel.refreshMillis", "面板刷新间隔",
                    false, 1000, 250, 60000, null, errors);
            panel.put("refreshMillis", refresh);
        }

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("transport", transport);
        config.put("listen", listen);
        config.put("bindAddress", bindAddress);
        config.put("identityFile", identityFile);
        if (clients.isEmpty()) {
            Map<String, Object> placeholder = new LinkedHashMap<>();
            placeholder.put("credentialFile", "./client.token");
            placeholder.put("protocols", List.of("tcp"));
            placeholder.put("ports", List.of());
            Map<String, Object> wrap = new LinkedHashMap<>();
            wrap.put("", placeholder);
            config.put("clients", wrap);
        } else {
            config.put("clients", clients);
        }
        if (!filters.isEmpty()) config.put("filters", filters);
        config.put("limits", limits);
        if (panel != null) config.put("panel", panel);
        return new Result(config, errors);
    }

    public static String yaml(Map<String, Object> config) {
        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        options.setPrettyFlow(false);
        options.setIndent(2);
        options.setIndicatorIndent(0);
        options.setAllowUnicode(true);
        options.setLineBreak(DumperOptions.LineBreak.UNIX);
        String body = new Yaml(options).dump(config);
        return "# Generated by Port Tunnel Server Launcher\n" + body;
    }

    private static List<String> parseProtocols(Object raw, String path, List<Map<String, String>> errors) {
        String text;
        if (raw instanceof List) {
            StringBuilder joined = new StringBuilder();
            for (Object item : (List<?>) raw) {
                if (joined.length() > 0) joined.append(' ');
                joined.append(String.valueOf(item));
            }
            text = joined.toString();
        } else if (raw instanceof String) {
            text = (String) raw;
        } else {
            text = raw == null ? "" : String.valueOf(raw);
        }
        List<String> result = new ArrayList<>();
        if (text.isBlank()) {
            error(errors, path, "至少选择一个协议（tcp 或 udp）");
            return result;
        }
        for (String token : text.trim().toLowerCase(Locale.ROOT).split("[,\\s]+")) {
            if (token.isEmpty()) continue;
            if (!token.equals("tcp") && !token.equals("udp")) {
                error(errors, path, "不支持协议：" + token);
                continue;
            }
            if (!result.contains(token)) result.add(token);
        }
        if (result.isEmpty()) error(errors, path, "至少选择一个协议（tcp 或 udp）");
        return result;
    }

    private static List<Object> parsePorts(Object raw, String path, List<Map<String, String>> errors) {
        List<Object> result = new ArrayList<>();
        List<?> items;
        if (raw instanceof List) {
            items = (List<?>) raw;
        } else if (raw == null) {
            items = List.of();
        } else if (raw instanceof String) {
            String text = ((String) raw).trim();
            if (text.isEmpty()) {
                items = List.of();
            } else {
                List<String> split = new ArrayList<>();
                for (String token : text.split("[,\\s]+")) if (!token.isEmpty()) split.add(token);
                items = split;
            }
        } else {
            items = List.of(String.valueOf(raw));
        }
        if (items.isEmpty()) {
            error(errors, path, "至少填写一个授权端口");
            return result;
        }
        for (Object item : items) {
            String token = String.valueOf(item).trim();
            String[] ends = token.split("-", -1);
            if (ends.length < 1 || ends.length > 2 || ends[0].isEmpty()
                    || (ends.length == 2 && ends[1].isEmpty())) {
                error(errors, path, "端口格式应为 7777 或 9000-9010：" + token);
                continue;
            }
            try {
                int start = Integer.parseInt(ends[0]);
                int end = ends.length == 1 ? start : Integer.parseInt(ends[1]);
                if (start < 1 || end > 65535 || start > end) {
                    error(errors, path, "端口超出范围或范围起点大于终点：" + token);
                    continue;
                }
                result.add(ends.length == 1 ? (Object) start : start + "-" + end);
            } catch (NumberFormatException error) {
                error(errors, path, "必须是整数端口：" + token);
            }
        }
        return result;
    }

    private static void error(List<Map<String, String>> errors, String field, String message) {
        Map<String, String> item = new LinkedHashMap<>();
        item.put("field", field);
        item.put("message", message);
        errors.add(item);
    }

    private static boolean hasError(List<Map<String, String>> errors, String field) {
        for (Map<String, String> item : errors) {
            if (field.equals(item.get("field"))) return true;
        }
        return false;
    }

    private static Map<String, Object> mapOf(Object value) {
        if (!(value instanceof Map)) return Map.of();
        @SuppressWarnings("unchecked")
        Map<String, Object> map = (Map<String, Object>) value;
        return map;
    }

    private static String optionalText(Object raw, String fallback) {
        if (raw == null) return fallback;
        if (!(raw instanceof String)) return fallback;
        String text = ((String) raw).strip();
        return text.isEmpty() ? fallback : text;
    }

    private static String requiredText(Object raw, String path, String label, List<Map<String, String>> errors) {
        if (!(raw instanceof String)) {
            if (raw != null && !(raw instanceof String)) {
                error(errors, path, label + "必须是文本");
            } else {
                error(errors, path, label + "必填");
            }
            return "";
        }
        String text = ((String) raw).strip();
        if (text.isEmpty()) {
            error(errors, path, label + "必填");
            return "";
        }
        return text;
    }

    private static Integer integer(Object raw, String path, String label, boolean required,
                                   Integer fallback, int min, int max, String unit,
                                   List<Map<String, String>> errors) {
        if (raw == null || (raw instanceof String && ((String) raw).isBlank())) {
            if (required) {
                error(errors, path, label + "必填");
                return fallback;
            }
            return fallback;
        }
        int value;
        if (raw instanceof Integer) {
            value = (Integer) raw;
        } else if (raw instanceof Long) {
            long number = (Long) raw;
            if (number < Integer.MIN_VALUE || number > Integer.MAX_VALUE) {
                error(errors, path, label + "超出整数范围");
                return fallback;
            }
            value = (int) number;
        } else if (raw instanceof Number) {
            double number = ((Number) raw).doubleValue();
            if (number != Math.rint(number) || number < Integer.MIN_VALUE || number > Integer.MAX_VALUE) {
                error(errors, path, label + "必须是整数");
                return fallback;
            }
            value = (int) number;
        } else if (raw instanceof String) {
            try {
                value = Integer.parseInt(((String) raw).strip());
            } catch (NumberFormatException error) {
                error(errors, path, label + "必须是整数");
                return fallback;
            }
        } else if (raw instanceof Boolean) {
            error(errors, path, label + "必须是整数");
            return fallback;
        } else {
            error(errors, path, label + "必须是整数");
            return fallback;
        }
        if (value < min || value > max) {
            error(errors, path, label + "需在 " + min + "–" + max + (unit == null ? "" : " " + unit) + " 之间");
            return fallback;
        }
        return value;
    }

    private static boolean bool(Object raw, String path, boolean fallback, List<Map<String, String>> errors) {
        if (raw == null) return fallback;
        if (raw instanceof Boolean) return (Boolean) raw;
        if (raw instanceof String) {
            String text = ((String) raw).strip().toLowerCase(Locale.ROOT);
            if (text.isEmpty()) return fallback;
            if (text.equals("true")) return true;
            if (text.equals("false")) return false;
        }
        error(errors, path, "必须是布尔值（true/false）");
        return fallback;
    }

    private static Path resolve(Path workDir, String value) {
        Path path = Path.of(value);
        return (path.isAbsolute() ? path : workDir.resolve(path)).normalize();
    }

    public static boolean validAddress(String text) {
        int split = text.lastIndexOf(':');
        if (split < 1) return false;
        String host = text.substring(0, split);
        if (host.startsWith("[") && host.endsWith("]")) host = host.substring(1, host.length() - 1);
        if (host.isEmpty()) return false;
        for (int i = 0; i < host.length(); i++) {
            if (Character.isWhitespace(host.charAt(i))) return false;
        }
        try {
            int port = Integer.parseInt(text.substring(split + 1));
            return port >= 1 && port <= 65535;
        } catch (NumberFormatException error) {
            return false;
        }
    }

    private static String hostOf(String address) {
        String host = address.substring(0, address.lastIndexOf(':'));
        if (host.startsWith("[") && host.endsWith("]")) host = host.substring(1, host.length() - 1);
        return host;
    }
}
