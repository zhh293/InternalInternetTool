package tunnel.quic.core;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * 进程级指标。客户端多连接后由多个 EventLoop 更新，读写均同步；累计流量走
 * LongAdder，避免数据面每个分片争用 Metrics 锁。R08/R09/R10
 */
public final class Metrics {
    private final Map<String, Long> values = new TreeMap<>();
    private final Map<String, LongAdder> totals = new ConcurrentHashMap<>();

    public synchronized void add(String key, long delta) {
        long value = values.merge(key, delta, Long::sum);
        if (value < 0) throw new IllegalStateException("negative metric " + key);
    }

    /** 数据面累计计数：无锁分片累加，面板采样时汇总。R10 */
    public void addTotal(String key, long delta) {
        totals.computeIfAbsent(key, ignored -> new LongAdder()).add(delta);
    }

    public synchronized void count(String key) {
        add(key, 1);
    }

    public synchronized void max(String key, long sample) {
        values.merge(key, sample, Math::max);
    }

    public synchronized long get(String key) {
        LongAdder total = totals.get(key);
        long accumulated = total == null ? 0L : total.sum();
        return values.getOrDefault(key, 0L) + accumulated;
    }

    public synchronized String snapshot() {
        return merged().toString();
    }

    /** 面板用不可变副本；按 TreeMap 顺序返回。R10 */
    public synchronized Map<String, Long> entries() {
        return Collections.unmodifiableMap(merged());
    }

    private Map<String, Long> merged() {
        Map<String, Long> copy = new TreeMap<>(values);
        totals.forEach((key, adder) -> copy.merge(key, adder.sum(), Long::sum));
        return copy;
    }
}
