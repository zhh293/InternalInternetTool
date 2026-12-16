package tunnel.quic.panel;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/**
 * 快照构造的共享工具：JSON、地址格式、诊断信号筛选与异步聚合。R10
 */
public final class PanelSnapshots {
    public static final String VERSION = "2.0";
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String[] SIGNAL_PREFIXES = {
            "login.reject.", "error.", "flow.reject.", "flow.close.", "open.error.",
            "udp.drop.", "tcp.pause.", "tcp.paused.", "session.close.", "reconnect"
    };

    private PanelSnapshots() {
    }

    public static byte[] json(Object value) {
        try {
            return JSON.writeValueAsBytes(value);
        } catch (Exception error) {
            throw new IllegalStateException("panel json", error);
        }
    }

    public static String address(InetSocketAddress address) {
        String host = address.getAddress() == null
                ? address.getHostString()
                : address.getAddress().getHostAddress();
        return (host.indexOf(':') >= 0 ? "[" + host + "]" : host) + ":" + address.getPort();
    }

    public static Map<String, Object> base(String role, String transport, long startedAt,
                                           int refreshMillis, long sampledAt,
                                           Map<String, Long> metrics) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("role", role);
        root.put("version", VERSION);
        root.put("transport", transport);
        root.put("startedAt", startedAt);
        root.put("uptimeMillis", Math.max(0, sampledAt - startedAt));
        root.put("sampledAt", sampledAt);
        root.put("refreshMillis", refreshMillis);
        root.put("metrics", new LinkedHashMap<>(metrics));
        root.put("signals", signals(metrics));
        return root;
    }

    /**
     * 诊断信号：拒绝、丢包、暂停、关闭原因与重连等非零计数；按计数降序、键名升序。
     * 累计流量和瞬时活动数不进入列表。R10
     */
    public static List<Map<String, Object>> signals(Map<String, Long> metrics) {
        List<Map.Entry<String, Long>> selected = new ArrayList<>();
        for (Map.Entry<String, Long> entry : metrics.entrySet()) {
            if (entry.getValue() == null || entry.getValue() <= 0) continue;
            if (!signalKey(entry.getKey())) continue;
            selected.add(entry);
        }
        selected.sort(Comparator.<Map.Entry<String, Long>>comparingLong(Map.Entry::getValue)
                .reversed().thenComparing(Map.Entry::getKey));
        List<Map<String, Object>> result = new ArrayList<>(Math.min(12, selected.size()));
        for (Map.Entry<String, Long> entry : selected.subList(0, Math.min(12, selected.size()))) {
            Map<String, Object> signal = new LinkedHashMap<>();
            signal.put("key", entry.getKey());
            signal.put("count", entry.getValue());
            result.add(signal);
        }
        return result;
    }

    private static boolean signalKey(String key) {
        if (key.endsWith(".") || key.startsWith("total.")) return false;
        for (String prefix : SIGNAL_PREFIXES) {
            if (key.startsWith(prefix)) return true;
        }
        return "reconnect".equals(key);
    }

    /** 汇总各 EventLoop 的限时快照；单个会话超时用 fallback(index) 替代。R10 */
    public static <T> CompletableFuture<List<T>> collect(
            List<? extends CompletionStage<T>> stages, long timeoutMillis, java.util.function.IntFunction<T> fallback) {
        List<CompletableFuture<T>> futures = new ArrayList<>(stages.size());
        for (int index = 0; index < stages.size(); index++) {
            int position = index;
            futures.add(stages.get(index).toCompletableFuture()
                    .orTimeout(timeoutMillis, TimeUnit.MILLISECONDS)
                    .exceptionally(error -> fallback.apply(position)));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(ignored -> {
                    List<T> result = new ArrayList<>(futures.size());
                    for (CompletableFuture<T> future : futures) result.add(future.join());
                    return result;
                });
    }
}
