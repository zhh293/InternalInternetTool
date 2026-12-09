package tunnel.quic.client.session;

import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Collectors;

/**
 * 客户端连接池：按 server.connections 建立 N 条独立 QUIC 连接。每条连接绑定
 * 一个 EventLoop、独立控制流和 MuxPool；服务端决定把每个访客的 OPEN 推到哪条
 * 连接，客户端只在该连接的 MuxPool 内按 streamId 查 MUX。R09
 */
public final class ClientPool {
    private final Runtime runtime;
    private final List<ClientSession> links;

    public ClientPool(Settings.Client config, Runtime runtime) throws Exception {
        this.runtime = runtime;
        List<ClientSession> created = new ArrayList<>(config.connections);
        for (int i = 0; i < config.connections; i++) {
            created.add(new ClientSession(config, runtime, runtime.nextLoop(), i));
        }
        this.links = List.copyOf(created);
    }

    public CompletionStage<Void> start() {
        runtime.metrics.add("links", links.size());
        return allOf(links.stream().map(ClientSession::start).collect(Collectors.toList()));
    }

    public CompletionStage<Void> stop() {
        return allOf(links.stream().map(ClientSession::stop).collect(Collectors.toList()));
    }

    public CompletableFuture<String> snapshotMetrics() {
        CompletableFuture<String> snapshot = new CompletableFuture<>();
        List<CompletableFuture<String>> states = links.stream()
                .map(ClientSession::snapshotMetrics)
                .collect(Collectors.toList());
        CompletableFuture.allOf(states.toArray(new CompletableFuture[0])).whenComplete((ignored, error) -> {
            if (error != null) {
                snapshot.complete("links=" + links.size() + " " + runtime.metrics.snapshot());
                return;
            }
            String detail = states.stream().map(CompletableFuture::join).collect(Collectors.joining("; "));
            int ready = (int) links.stream().filter(link -> link.state() == ClientSession.State.READY).count();
            snapshot.complete("links=" + links.size() + " ready=" + ready + " [" + detail + "] "
                    + runtime.metrics.snapshot());
        });
        return snapshot;
    }

    public List<ClientSession> links() {
        return links;
    }

    public int size() {
        return links.size();
    }

    private static CompletionStage<Void> allOf(List<CompletionStage<Void>> stages) {
        return CompletableFuture.allOf(stages.stream()
                .map(CompletionStage::toCompletableFuture)
                .toArray(CompletableFuture[]::new));
    }
}
