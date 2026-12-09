package tunnel.quic.core;

import java.util.Map;
import java.util.TreeMap;

/**
 * 进程级指标。客户端多连接后由多个 EventLoop 更新，读写均同步。R08/R09
 */
public final class Metrics {
    private final Map<String, Long> values = new TreeMap<>();

    public synchronized void add(String key, long delta) {
        long value = values.merge(key, delta, Long::sum);
        if (value < 0) throw new IllegalStateException("negative metric " + key);
    }

    public synchronized void count(String key) {
        add(key, 1);
    }

    public synchronized void max(String key, long sample) {
        values.merge(key, sample, Math::max);
    }

    public synchronized long get(String key) {
        return values.getOrDefault(key, 0L);
    }

    public synchronized String snapshot() {
        return values.toString();
    }
}
