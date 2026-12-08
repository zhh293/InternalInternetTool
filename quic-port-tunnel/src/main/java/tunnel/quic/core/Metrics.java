package tunnel.quic.core;

import java.util.*;

public final class Metrics {
    private final Map<String, Long> values = new TreeMap<>();
    public void add(String key, long delta) {
        long value = values.merge(key, delta, Long::sum);
        if (value < 0) throw new IllegalStateException("negative metric " + key);
    }
    public void count(String key) { add(key, 1); }
    public void max(String key, long sample) { values.merge(key, sample, Math::max); }
    public String snapshot() { return values.toString(); }
}

