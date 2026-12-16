package tunnel.quic.launcher;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import tunnel.quic.bootstrap.Settings;

import java.io.IOException;
import java.io.Reader;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/** 启动面板配置：监听地址、可选访问令牌、工作目录与启动角色（客户端/服务端）。 */
public final class LauncherConfig {
    /** 启动面板角色；CLIENT 为本地客户端启动器，SERVER 为本地服务端启动器。 */
    public enum Role {
        CLIENT("launcher", "launcher", "127.0.0.1:9090", "runtime/launcher", "../runtime/launcher"),
        SERVER("launcher-server", "server-launcher", "127.0.0.1:9092", "runtime/server-launcher",
                "../runtime/server-launcher"),
        OPS("ops", "ops-launcher", "127.0.0.1:9094", "runtime/ops", "../runtime/ops");

        public final String command;
        public final String healthRole;
        public final String defaultListen;
        public final String defaultWorkDirFromCwd;
        public final String defaultWorkDirFromFile;

        Role(String command, String healthRole, String defaultListen, String defaultWorkDirFromCwd,
             String defaultWorkDirFromFile) {
            this.command = command;
            this.healthRole = healthRole;
            this.defaultListen = defaultListen;
            this.defaultWorkDirFromCwd = defaultWorkDirFromCwd;
            this.defaultWorkDirFromFile = defaultWorkDirFromFile;
        }
    }

    public final InetSocketAddress listen;
    public final String token;
    public final Path workDir;
    public final Role role;

    private LauncherConfig(InetSocketAddress listen, String token, Path workDir, Role role) {
        if (listen == null) throw new IllegalArgumentException("invalid launcher listen");
        if (role == null) role = Role.CLIENT;
        if (token != null && (token.isEmpty() || token.length() > 4096)) {
            throw new IllegalArgumentException("invalid launcher token");
        }
        if (!listen.getAddress().isLoopbackAddress() && token == null) {
            throw new IllegalArgumentException("launcher tokenFile is required for non-loopback listen");
        }
        this.listen = listen;
        this.token = token;
        this.workDir = workDir;
        this.role = role;
    }

    /** file 为 null 时使用客户端启动器默认值：127.0.0.1:9090，工作目录 ./runtime/launcher。 */
    public static LauncherConfig load(Path file) throws IOException {
        return load(file, Role.CLIENT);
    }

    /** 按角色加载启动器配置；file 为 null 时使用该角色的默认监听与工作目录。 */
    public static LauncherConfig load(Path file, Role role) throws IOException {
        if (role == null) role = Role.CLIENT;
        if (file == null) {
            Path work = Path.of(System.getProperty("user.dir"), role.defaultWorkDirFromCwd)
                    .toAbsolutePath().normalize();
            InetSocketAddress listen;
            try {
                listen = Settings.address(role.defaultListen);
            } catch (UnknownHostException | RuntimeException error) {
                throw new IllegalArgumentException("invalid launcher listen");
            }
            return new LauncherConfig(listen, null, work, role);
        }
        Map<String, Object> root = read(file);
        String listenText = string(root, "listen", role.defaultListen);
        InetSocketAddress listen;
        try {
            listen = Settings.address(listenText);
        } catch (UnknownHostException | RuntimeException error) {
            throw new IllegalArgumentException("invalid launcher listen");
        }
        String token = null;
        Object tokenFile = root.get("tokenFile");
        if (tokenFile != null) {
            if (!(tokenFile instanceof String) || ((String) tokenFile).isBlank()) {
                throw new IllegalArgumentException("invalid launcher tokenFile");
            }
            Path filePath = file.toAbsolutePath().getParent().resolve((String) tokenFile).normalize();
            String text = Files.readString(filePath, StandardCharsets.UTF_8).strip();
            if (text.isEmpty() || text.length() > 4096) {
                throw new IllegalArgumentException("invalid launcher token file");
            }
            token = text;
        }
        String workText = string(root, "workDir", role.defaultWorkDirFromFile);
        Path base = file.toAbsolutePath().getParent();
        Path work = base.resolve(workText).toAbsolutePath().normalize();
        return new LauncherConfig(listen, token, work, role);
    }

    private static Map<String, Object> read(Path file) throws IOException {
        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            Object loaded = new Yaml(new SafeConstructor(options)).load(reader);
            if (loaded == null) return Map.of();
            if (!(loaded instanceof Map)) throw new IllegalArgumentException("expected YAML mapping");
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) loaded;
            for (Object key : map.keySet()) {
                if (!(key instanceof String)) throw new IllegalArgumentException("invalid YAML key");
            }
            return map;
        }
    }

    private static String string(Map<String, Object> root, String key, String fallback) {
        Object value = root.get(key);
        if (value == null) return fallback;
        if (!(value instanceof String) || ((String) value).isBlank()) {
            throw new IllegalArgumentException("invalid " + key);
        }
        return ((String) value).strip();
    }
}
