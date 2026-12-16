package tunnel.quic.panel;

import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.client.session.ClientPool;
import tunnel.quic.client.session.ClientSession;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * 客户端面板快照：静态配置 + 每条连接的状态/预算 + 进程指标。凭据与密钥路径不进入
 * 返回对象；连接数据经各自 EventLoop 采集。R10
 */
public final class ClientPanelSource implements PanelSource {
    private static final long COLLECT_MILLIS = 1000;

    private final Settings.Client config;
    private final ClientPool pool;
    private final Runtime runtime;
    private final long startedAt;

    public ClientPanelSource(Settings.Client config, ClientPool pool, Runtime runtime, long startedAt) {
        this.config = config;
        this.pool = pool;
        this.runtime = runtime;
        this.startedAt = startedAt;
    }

    @Override
    public String role() {
        return "client";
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
        List<CompletionStage<ClientSession.Snapshot>> stages = new ArrayList<>(pool.size());
        for (ClientSession link : pool.links()) stages.add(link.snapshot());
        CompletableFuture<List<ClientSession.Snapshot>> collected = PanelSnapshots.collect(
                stages, COLLECT_MILLIS, ClientSession.Snapshot::unknown);
        return collected.thenApply(this::build);
    }

    private Map<String, Object> build(List<ClientSession.Snapshot> links) {
        long sampledAt = System.currentTimeMillis();
        Map<String, Object> root = PanelSnapshots.base("client",
                config.transport.name().toLowerCase(Locale.ROOT), startedAt, refreshMillis(),
                sampledAt, runtime.metrics.entries());

        Map<String, Object> client = new LinkedHashMap<>();
        client.put("clientId", config.id);
        client.put("endpoint", PanelSnapshots.address(config.endpoint));
        client.put("connections", config.connections);
        client.put("ioThreads", config.ioThreads());

        Map<String, Object> limits = new LinkedHashMap<>();
        limits.put("tcp", config.limits.tcp);
        limits.put("udp", config.limits.udp);
        limits.put("opening", config.limits.opening);
        limits.put("tcpBudget", config.limits.tcpBudget);
        limits.put("tcpChunk", config.limits.tcpChunk);
        limits.put("maxDatagram", config.limits.maxDatagram);
        limits.put("udpSessionPackets", config.limits.udpSessionPackets);
        limits.put("udpSessionBytes", config.limits.udpSessionBytes);
        client.put("limits", limits);

        List<Map<String, Object>> mappings = new ArrayList<>(config.mappings.size());
        for (Settings.Mapping mapping : config.mappings.values()) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", mapping.id());
            item.put("protocol", mapping.protocol());
            item.put("remotePort", mapping.remotePort());
            item.put("localAddress", PanelSnapshots.address(mapping.local));
            mappings.add(item);
        }
        client.put("mappings", mappings);

        List<Map<String, Object>> items = new ArrayList<>(links.size());
        int ready = 0;
        int activeTcp = 0;
        int activeUdp = 0;
        int opening = 0;
        int muxes = 0;
        for (ClientSession.Snapshot link : links) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("link", link.link);
            item.put("state", link.state.name());
            item.put("sessionId", link.sessionId);
            item.put("generation", link.generation);
            item.put("attempts", link.attempts);
            item.put("draining", link.draining);
            item.put("datagramLimit", link.datagramLimit);
            item.put("eventLoop", link.eventLoop);
            item.put("activeTcp", link.activeTcp);
            item.put("activeUdp", link.activeUdp);
            item.put("opening", link.opening);
            item.put("muxes", link.muxes);
            item.put("tcpBytes", link.tcpBytes);
            item.put("udpPackets", link.udpPackets);
            item.put("udpBytes", link.udpBytes);
            items.add(item);
            if (link.state == ClientSession.State.READY) ready++;
            activeTcp += link.activeTcp;
            activeUdp += link.activeUdp;
            opening += link.opening;
            muxes += link.muxes;
        }
        client.put("links", items);

        Map<String, Object> totals = new LinkedHashMap<>();
        totals.put("ready", ready);
        totals.put("activeTcp", activeTcp);
        totals.put("activeUdp", activeUdp);
        totals.put("opening", opening);
        totals.put("muxes", muxes);
        client.put("totals", totals);

        root.put("client", client);
        return root;
    }
}
