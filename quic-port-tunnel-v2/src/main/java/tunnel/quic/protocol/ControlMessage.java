package tunnel.quic.protocol;

import java.util.List;

/** 控制流上的不可变消息值对象。字段按消息类型使用，Codec 负责校验。R02 */
public final class ControlMessage {
    public enum Type {
        LOGIN(1),
        LOGIN_OK(2),
        REGISTER(3),
        REGISTER_OK(4),
        ERROR(5),
        PING(6),
        PONG(7),
        OPEN(8),
        OPEN_OK(9),
        OPEN_ERR(10);

        public final int id;

        Type(int id) {
            this.id = id;
        }

        public static Type fromId(int id) {
            for (Type type : values()) {
                if (type.id == id) return type;
            }
            throw new IllegalArgumentException("unknown message type " + id);
        }
    }

    public final Type type;
    public final long seq;
    public final String clientId;
    public final String credential;
    public final String sessionId;
    public final boolean datagram;
    public final List<MappingSpec> mappings;
    public final ErrorCode error;
    public final String mappingId;

    private ControlMessage(Type type, long seq, String clientId, String credential, String sessionId,
                           boolean datagram, List<MappingSpec> mappings, ErrorCode error, String mappingId) {
        this.type = type;
        this.seq = seq;
        this.clientId = clientId;
        this.credential = credential;
        this.sessionId = sessionId;
        this.datagram = datagram;
        this.mappings = mappings;
        this.error = error;
        this.mappingId = mappingId;
    }

    public static ControlMessage login(String clientId, String credential) {
        return new ControlMessage(Type.LOGIN, -1, clientId, credential, null, false, null, null, null);
    }

    public static ControlMessage loginOk(String sessionId, boolean datagram) {
        return new ControlMessage(Type.LOGIN_OK, -1, null, null, sessionId, datagram, null, null, null);
    }

    public static ControlMessage register(long seq, List<MappingSpec> mappings) {
        return new ControlMessage(Type.REGISTER, seq, null, null, null, false, List.copyOf(mappings), null, null);
    }

    public static ControlMessage registerOk(long seq, List<MappingSpec> mappings) {
        return new ControlMessage(Type.REGISTER_OK, seq, null, null, null, false, List.copyOf(mappings), null, null);
    }

    public static ControlMessage error(long seq, ErrorCode error, String mappingId) {
        return new ControlMessage(Type.ERROR, seq, null, null, null, false, null, error, mappingId);
    }

    public static ControlMessage ping(long seq) {
        return new ControlMessage(Type.PING, seq, null, null, null, false, null, null, null);
    }

    public static ControlMessage pong(long seq) {
        return new ControlMessage(Type.PONG, seq, null, null, null, false, null, null, null);
    }
}
