package tunnel.quic.server.session;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * clientId → 已认证会话集合，每个 clientId 最多 sessionsPerClient 个会话。R01/R09
 *
 * 服务端 QUIC 单 socket 共享一个 EventLoop，注册和注销在该线程完成；启动/停止
 * 线程会读取快照，因此所有访问同步。
 */
public final class SessionRegistry {
    private final Map<String, List<ServerSession>> sessions = new HashMap<>();
    private final int perClient;
    private int total;

    public SessionRegistry() {
        this(1);
    }

    public SessionRegistry(int perClient) {
        if (perClient < 1) throw new IllegalArgumentException("sessionsPerClient must be positive");
        this.perClient = perClient;
    }

    public synchronized boolean register(String clientId, ServerSession session) {
        List<ServerSession> links = sessions.computeIfAbsent(clientId, ignored -> new ArrayList<>());
        if (links.size() >= perClient) return false;
        links.add(session);
        total++;
        return true;
    }

    public synchronized void remove(String clientId, ServerSession session) {
        if (clientId == null) return;
        List<ServerSession> links = sessions.get(clientId);
        if (links == null) return;
        if (links.remove(session)) total--;
        if (links.isEmpty()) sessions.remove(clientId, links);
    }

    public synchronized ServerSession get(String clientId) {
        List<ServerSession> links = sessions.get(clientId);
        return links == null || links.isEmpty() ? null : links.get(0);
    }

    public synchronized List<ServerSession> sessions(String clientId) {
        List<ServerSession> links = sessions.get(clientId);
        return links == null ? List.of() : Collections.unmodifiableList(new ArrayList<>(links));
    }

    /** 活动会话总数（不是 clientId 数）。R09 */
    public synchronized int size() {
        return total;
    }

    public synchronized int clientCount() {
        return sessions.size();
    }

    public synchronized List<ServerSession> snapshot() {
        List<ServerSession> all = new ArrayList<>(total);
        for (List<ServerSession> links : sessions.values()) all.addAll(links);
        return Collections.unmodifiableList(all);
    }
}
