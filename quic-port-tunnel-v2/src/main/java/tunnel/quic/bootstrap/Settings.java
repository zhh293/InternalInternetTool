package tunnel.quic.bootstrap;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import tunnel.quic.protocol.MappingSpec;

import java.io.IOException;
import java.io.Reader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** YAML 配置模型。相对路径以配置文件所在目录为基准。R01 */
public final class Settings {
    public enum Transport {
        QUIC,
        TCP;

        static Transport parse(Object value) {
            if (value == null) return QUIC;
            if (!(value instanceof String)) throw new IllegalArgumentException("invalid transport");
            String name = ((String) value).strip();
            if ("quic".equalsIgnoreCase(name)) return QUIC;
            if ("tcp".equalsIgnoreCase(name)) return TCP;
            throw new IllegalArgumentException("invalid transport: " + value);
        }
    }

    private Settings() {
    }

    /** 只读观测面板配置；`panel:` 段缺省表示不启动。R10 */
    public static final class Panel {
        public final InetSocketAddress listen;
        public final String token;
        public final int refreshMillis;

        public Panel(InetSocketAddress listen, String token, int refreshMillis) {
            if (listen == null) throw new IllegalArgumentException("invalid panel listen");
            if (refreshMillis < 250 || refreshMillis > 60000) {
                throw new IllegalArgumentException("invalid panel refreshMillis");
            }
            if (token != null && (token.isEmpty() || token.length() > 4096)) {
                throw new IllegalArgumentException("invalid panel token");
            }
            if (!listen.getAddress().isLoopbackAddress() && token == null) {
                throw new IllegalArgumentException("panel tokenFile is required for non-loopback listen");
            }
            this.listen = listen;
            this.token = token;
            this.refreshMillis = refreshMillis;
        }

        static Panel parse(Path file, Map<String, Object> root) throws IOException {
            if (!root.containsKey("panel")) return null;
            Map<String, Object> cfg = section(root.get("panel"));
            Object listenValue = cfg.getOrDefault("listen", "127.0.0.1:9090");
            if (!(listenValue instanceof String)) throw new IllegalArgumentException("invalid panel listen");
            InetSocketAddress listen = address((String) listenValue);
            String token = cfg.containsKey("tokenFile") ? credential(path(file, cfg, "tokenFile")) : null;
            return new Panel(listen, token, integer(cfg, "refreshMillis", 1000, 250, 60000));
        }
    }

    public static final class Limits {
        public final int mappings;
        public final int tcp;
        public final int udp;
        public final int opening;
        public final int maxClients;
        public final int sessionsPerClient;
        public final int ioThreads;
        public final int loginMillis;
        public final int openMillis;
        public final int heartbeatMillis;
        public final int deadMillis;
        public final int udpIdleMillis;
        public final int drainMillis;
        public final int tcpBudget;
        public final int tcpChunk;
        public final int maxDatagram;
        public final int udpAssociationPackets;
        public final int udpAssociationBytes;
        public final int udpSessionPackets;
        public final int udpSessionBytes;
        public final int datagramQueue;
        public final boolean datagram;
        public final Map<String, Integer> filters;

        Limits(Map<String, Object> root) {
            Map<String, Object> cfg = optionalSection(root, "limits");
            mappings = integer(cfg, "mappings", 128, 1, 500);
            tcp = integer(cfg, "tcp", 64, 1, 512);
            udp = integer(cfg, "udp", 64, 1, 512);
            opening = integer(cfg, "opening", 32, 1, 1024);
            maxClients = integer(cfg, "maxClients", 32, 1, 256);
            sessionsPerClient = integer(cfg, "sessionsPerClient", 1, 1, 64);
            ioThreads = integer(cfg, "ioThreads", 0, 0, 64);
            loginMillis = integer(cfg, "loginMillis", 5000, 100, 60000);
            openMillis = integer(cfg, "openMillis", 5000, 100, 60000);
            heartbeatMillis = integer(cfg, "heartbeatMillis", 2000, 100, 60000);
            deadMillis = integer(cfg, "deadMillis", 8000, heartbeatMillis + 1, 180000);
            udpIdleMillis = integer(cfg, "udpIdleMillis", 30000, 100, 3600000);
            drainMillis = integer(cfg, "drainMillis", 5000, 100, 60000);
            tcpBudget = integer(cfg, "tcpBudget", 16 * 1024 * 1024, 64 * 1024, 1024 * 1024 * 1024);
            tcpChunk = integer(cfg, "tcpChunk", 16 * 1024, 1024, 64 * 1024);
            maxDatagram = integer(cfg, "maxDatagram", 1350, 1200, 65527);
            udpAssociationPackets = integer(cfg, "udpAssociationPackets", 8, 1, 1024);
            udpAssociationBytes = integer(cfg, "udpAssociationBytes", 8 * 1360, 1350, 8 * 1024 * 1024);
            udpSessionPackets = integer(cfg, "udpSessionPackets", 128, 1, 65536);
            udpSessionBytes = integer(cfg, "udpSessionBytes", 128 * 1360, 1350, 256 * 1024 * 1024);
            datagramQueue = integer(cfg, "datagramQueue", 32, 1, 4096);
            Object enabled = cfg.getOrDefault("datagram", Boolean.TRUE);
            if (!(enabled instanceof Boolean)) throw new IllegalArgumentException("invalid datagram");
            datagram = (Boolean) enabled;
            Map<String, Integer> ordered = new HashMap<>();
            optionalSection(root, "filters").forEach((name, value) -> {
                if (!(value instanceof Integer)) throw new IllegalArgumentException("invalid filter order");
                ordered.put(name, (Integer) value);
            });
            filters = Map.copyOf(ordered);
        }
    }

    public static final class Mapping {
        public final MappingSpec spec;
        public final InetSocketAddress local;

        public Mapping(String id, String protocol, int remotePort, InetSocketAddress local) {
            this.spec = new MappingSpec(id, protocol, remotePort);
            if (local == null) throw new IllegalArgumentException("missing local address");
            this.local = local;
        }

        public String id() {
            return spec.id;
        }

        public String protocol() {
            return spec.protocol;
        }

        public int remotePort() {
            return spec.remotePort;
        }

        public boolean udp() {
            return spec.udp();
        }
    }

    public static final class Client {
        public final InetSocketAddress endpoint;
        public final Path publicKey;
        public final String id;
        public final String credential;
        public final int connections;
        public final Transport transport;
        public final Map<String, Mapping> mappings;
        public final Limits limits;
        public final Panel panel;

        public Client(Path file) throws IOException {
            Map<String, Object> root = read(file);
            Map<String, Object> server = section(root.get("server"));
            limits = new Limits(root);
            transport = Transport.parse(root.get("transport"));
            panel = Panel.parse(file, root);
            endpoint = address(string(server, "endpoint"));
            publicKey = path(file, server, "trustedPublicKeyFile");
            id = string(server, "clientId");
            if (!MappingSpec.validIdentifier(id)) throw new IllegalArgumentException("invalid clientId");
            connections = integer(server, "connections", 1, 1, 32);
            credential = credential(path(file, server, "credentialFile"));
            Map<String, Mapping> index = new LinkedHashMap<>();
            for (Object value : list(root, "mappings")) {
                Map<String, Object> mapping = section(value);
                Mapping entry = new Mapping(string(mapping, "id"), string(mapping, "protocol"),
                        integer(mapping, "remotePort", 0, 1, 65535), address(string(mapping, "localAddress")));
                if (index.putIfAbsent(entry.id(), entry) != null) {
                    throw new IllegalArgumentException("duplicate mapping " + entry.id());
                }
            }
            if (index.isEmpty() || index.size() > limits.mappings) throw new IllegalArgumentException("mapping count");
            mappings = Collections.unmodifiableMap(index);
        }

        /** 默认每条连接一个 EventLoop；显式 ioThreads 优先。R09 */
        public int ioThreads() {
            return limits.ioThreads > 0 ? limits.ioThreads : connections;
        }
    }

    public static final class Permission {
        public final String credential;
        private final Set<String> protocols;
        private final List<int[]> ranges;
        private final List<String> portRanges;

        Permission(Path file, Map<String, Object> rule) throws IOException {
            credential = credential(path(file, rule, "credentialFile"));
            protocols = new HashSet<>();
            for (Object value : list(rule, "protocols")) {
                if (!(value instanceof String) || !("tcp".equals(value) || "udp".equals(value))) {
                    throw new IllegalArgumentException("invalid protocol permission");
                }
                protocols.add((String) value);
            }
            ranges = new ArrayList<>();
            portRanges = new ArrayList<>();
            for (Object value : list(rule, "ports")) {
                String[] ends = String.valueOf(value).split("-", -1);
                if (ends.length > 2) throw new IllegalArgumentException("invalid permitted port range");
                int start = Integer.parseInt(ends[0]);
                int end = ends.length == 1 ? start : Integer.parseInt(ends[1]);
                if (start < 1 || end > 65535 || start > end) {
                    throw new IllegalArgumentException("invalid permitted port range");
                }
                ranges.add(new int[]{start, end});
                portRanges.add(ends.length == 1 ? String.valueOf(start) : start + "-" + end);
            }
        }

        /** 面板展示用；只暴露协议与端口段，不暴露凭据。R10 */
        public List<String> protocols() {
            List<String> names = new ArrayList<>(protocols);
            Collections.sort(names);
            return List.copyOf(names);
        }

        public List<String> ports() {
            return List.copyOf(portRanges);
        }

        public boolean allows(MappingSpec mapping) {
            if (!protocols.contains(mapping.protocol)) return false;
            for (int[] range : ranges) {
                if (mapping.remotePort >= range[0] && mapping.remotePort <= range[1]) return true;
            }
            return false;
        }
    }

    public static final class Server {
        public final InetSocketAddress endpoint;
        public final InetAddress bindAddress;
        public final Path identity;
        public final Transport transport;
        public final Limits limits;
        public final Map<String, Permission> permissions;
        public final Panel panel;

        public Server(Path file) throws IOException {
            Map<String, Object> root = read(file);
            limits = new Limits(root);
            transport = Transport.parse(root.get("transport"));
            panel = Panel.parse(file, root);
            endpoint = address(string(root, "listen"));
            bindAddress = InetAddress.getByName(string(root, "bindAddress"));
            identity = path(file, root, "identityFile");
            Map<String, Permission> index = new HashMap<>();
            for (Map.Entry<String, Object> entry : section(root.get("clients")).entrySet()) {
                if (!MappingSpec.validIdentifier(entry.getKey())) throw new IllegalArgumentException("invalid clientId");
                index.put(entry.getKey(), new Permission(file, section(entry.getValue())));
            }
            permissions = Map.copyOf(index);
        }

        /** 服务端 QUIC 监听器数量；每个监听器独立 UDP socket/EventLoop，用 SO_REUSEPORT 共享端口。R09 */
        public int ioThreads() {
            return Math.max(1, limits.ioThreads);
        }
    }

    private static String credential(Path file) throws IOException {
        String token = Files.readString(file).strip();
        if (token.isEmpty() || token.length() > 4096) throw new IllegalArgumentException("invalid credential file");
        return token;
    }

    private static Map<String, Object> read(Path file) throws IOException {
        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        try (Reader reader = Files.newBufferedReader(file)) {
            return section(new Yaml(new SafeConstructor(options)).load(reader));
        }
    }

    private static Path path(Path file, Map<String, Object> cfg, String key) {
        return file.toAbsolutePath().getParent().resolve(string(cfg, key)).normalize();
    }

    public static InetSocketAddress address(String text) throws UnknownHostException {
        int split = text.lastIndexOf(':');
        if (split < 1) throw new IllegalArgumentException("expected host:port");
        String host = text.substring(0, split);
        if (host.startsWith("[") && host.endsWith("]")) host = host.substring(1, host.length() - 1);
        int port = Integer.parseInt(text.substring(split + 1));
        if (port < 1 || port > 65535) throw new IllegalArgumentException("invalid port");
        return new InetSocketAddress(InetAddress.getByName(host), port);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> section(Object value) {
        if (!(value instanceof Map)) throw new IllegalArgumentException("expected YAML mapping");
        Map<?, ?> map = (Map<?, ?>) value;
        for (Object key : map.keySet()) {
            if (!(key instanceof String)) throw new IllegalArgumentException("invalid YAML key");
        }
        return (Map<String, Object>) map;
    }

    private static Map<String, Object> optionalSection(Map<String, Object> root, String key) {
        return root.containsKey(key) ? section(root.get(key)) : Map.of();
    }

    private static List<?> list(Map<String, Object> root, String key) {
        Object value = root.get(key);
        if (!(value instanceof List)) throw new IllegalArgumentException("expected list " + key);
        return (List<?>) value;
    }

    private static String string(Map<String, Object> root, String key) {
        Object value = root.get(key);
        if (!(value instanceof String) || ((String) value).isBlank()) {
            throw new IllegalArgumentException("invalid " + key);
        }
        return (String) value;
    }

    private static int integer(Map<String, Object> root, String key, int fallback, int min, int max) {
        Object value = root.getOrDefault(key, fallback);
        if (!(value instanceof Integer) || (int) value < min || (int) value > max) {
            throw new IllegalArgumentException("invalid " + key);
        }
        return (int) value;
    }
}
