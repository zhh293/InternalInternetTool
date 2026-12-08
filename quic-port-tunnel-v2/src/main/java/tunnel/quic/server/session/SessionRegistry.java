package tunnel.quic.server.session;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** clientId → 已认证会话。所有调用都在 EventLoop 上。R01 */
public final class SessionRegistry {
    private final Map<String, ServerSession> sessions = new HashMap<>();

    public boolean register(String clientId, ServerSession session) {
        return sessions.putIfAbsent(clientId, session) == null;
    }

    public void remove(String clientId, ServerSession session) {
        sessions.remove(clientId, session);
    }

    public ServerSession get(String clientId) {
        return sessions.get(clientId);
    }

    public int size() {
        return sessions.size();
    }

    public List<ServerSession> snapshot() {
        return List.copyOf(sessions.values());
    }
}
