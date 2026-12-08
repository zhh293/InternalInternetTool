package tunnel.quic.core;

import java.util.Map;
import java.util.TreeMap;

/** 进程级指标。所有更新都在 EventLoop 上完成。R08 */
public final class Metrics {
    private final Map<String, Long> values = new TreeMap<>();

    public void add(String key, long delta) {
        long value = values.merge(key, delta, Long::sum);
        if (value < 0) throw new IllegalStateException("negative metric " + key);
    }

    public void count(String key) {
        add(key, 1);
    }

    public void max(String key, long sample) {
        values.merge(key, sample, Math::max);
    }

    public long get(String key) {
        return values.getOrDefault(key, 0L);
    }

    public String snapshot() {
        return values.toString();
    }
}
