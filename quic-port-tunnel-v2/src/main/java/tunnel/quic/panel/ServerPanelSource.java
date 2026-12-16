package tunnel.quic.panel;

import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.server.binding.BindingRegistry;
import tunnel.quic.server.binding.PortBinding;
import tunnel.quic.server.session.ServerSession;
import tunnel.quic.server.session.SessionRegistry;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * 服务端面板快照：配置、权限、已认证会话、端口绑定与指标。权限只输出协议和端口段，
 * 不输出凭据或文件路径；会话数据经连接 EventLoop 采集。R10
 */
public final class ServerPanelSource implements PanelSource {
    private static final long COLLECT_MILLIS = 1000;

    private final Settings.Server config;
    private final SessionRegistry registry;
    private final BindingRegistry bindings;
    private final Runtime runtime;
    private final long startedAt;

    public ServerPanelSource(Settings.Server config, SessionRegistry registry, BindingRegistry bindings,
                             Runtime runtime, long startedAt) {
        this.config = config;
        this.registry = registry;
        this.bindings = bindings;
        this.runtime = runtime;
        this.startedAt = startedAt;
    }

    @Override
    public String role() {
        return "server";
    }

    @Override
    public int refreshMillis() {
        return config.panel == null ? 1000 : config.panel.refreshMillis;
    }

    @Override
    public long startedAt() {
        return startedAt;
    }

    @Override
    public CompletionStage<Map<String, Object>> snapshot() {
        List<ServerSession> live = registry.snapshot();
        List<CompletionStage<ServerSession.Snapshot>> stages = new ArrayList<>(live.size());
        for (ServerSession session : live) stages.add(session.snapshot());
        CompletableFuture<List<ServerSession.Snapshot>> collected = PanelSnapshots.collect(
                stages, COLLECT_MILLIS, ignored -> ServerSession.Snapshot.unknown());
        return collected.thenApply(sessions -> build(sessions, bindings.snapshot()));
    }

    private Map<String, Object> build(List<ServerSession.Snapshot> sessions,
                                      List<PortBinding.Snapshot> bindingSnapshots) {
        long sampledAt = System.currentTimeMillis();
        Map<String, Object> root = PanelSnapshots.base("server",
                config.transport.name().toLowerCase(Locale.ROOT), startedAt, refreshMillis(),
                sampledAt, runtime.metrics.entries());

        Map<String, Object> server = new LinkedHashMap<>();
        server.put("listen", PanelSnapshots.address(config.endpoint));
        server.put("bindAddress", config.bindAddress.getHostAddress());
        server.put("ioThreads", config.ioThreads());

        Map<String, Object> limits = new LinkedHashMap<>();
        limits.put("sessionsPerClient", config.limits.sessionsPerClient);
        limits.put("maxClients", config.limits.maxClients);
        limits.put("tcp", config.limits.tcp);
        limits.put("udp", config.limits.udp);
        limits.put("opening", config.limits.opening);
        limits.put("maxDatagram", config.limits.maxDatagram);
        limits.put("tcpBudget", config.limits.tcpBudget);
        limits.put("tcpChunk", config.limits.tcpChunk);
        server.put("limits", limits);

        List<Map<String, Object>> permissions = new ArrayList<>(config.permissions.size());
        config.permissions.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("clientId", entry.getKey());
                    item.put("protocols", entry.getValue().protocols());
                    item.put("ports", entry.getValue().ports());
                    permissions.add(item);
                });
        server.put("permissions", permissions);

        List<Map<String, Object>> sessionItems = new ArrayList<>(sessions.size());
        int activeTcp = 0;
        int activeUdp = 0;
        int opening = 0;
        for (ServerSession.Snapshot session : sessions) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("sessionId", session.sessionId);
            item.put("clientId", session.clientId);
            item.put("state", session.state);
            item.put("eventLoop", session.eventLoop);
            item.put("draining", session.draining);
            item.put("datagramLimit", session.datagramLimit);
            item.put("activeTcp", session.activeTcp);
            item.put("activeUdp", session.activeUdp);
            item.put("opening", session.opening);
            item.put("flows", session.flows);
            item.put("tcpBytes", session.tcpBytes);
            item.put("udpPackets", session.udpPackets);
            item.put("udpBytes", session.udpBytes);
            sessionItems.add(item);
            activeTcp += session.activeTcp;
            activeUdp += session.activeUdp;
            opening += session.opening;
        }
        server.put("sessions", sessionItems);

        List<Map<String, Object>> bindingItems = new ArrayList<>(bindingSnapshots.size());
        int published = 0;
        int visitors = 0;
        int udpVisitors = 0;
        for (PortBinding.Snapshot binding : bindingSnapshots) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("key", binding.key);
            item.put("mappingId", binding.mappingId);
            item.put("protocol", binding.protocol);
            item.put("port", binding.port);
            item.put("clientId", binding.clientId);
            item.put("published", binding.published);
            item.put("closing", binding.closing);
            item.put("members", binding.members);
            item.put("visitors", binding.visitors);
            item.put("udpVisitors", binding.udpVisitors);
            bindingItems.add(item);
            if (binding.published) published++;
            visitors += binding.visitors;
            udpVisitors += binding.udpVisitors;
        }
        server.put("bindings", bindingItems);

        Map<String, Object> totals = new LinkedHashMap<>();
        totals.put("sessions", sessions.size());
        totals.put("bindings", published);
        totals.put("activeTcp", activeTcp);
        totals.put("activeUdp", activeUdp);
        totals.put("opening", opening);
        totals.put("visitors", visitors);
        totals.put("udpVisitors", udpVisitors);
        server.put("totals", totals);

        root.put("server", server);
        return root;
    }
}
