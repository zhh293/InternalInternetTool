package tunnel.quic.protocol;

/** 线上注册的映射描述。本地目标地址只存在于客户端配置，不进入此对象。R03 */
public final class MappingSpec {
    public final String id;
    public final String protocol;
    public final int remotePort;

    public MappingSpec(String id, String protocol, int remotePort) {
        if (!validIdentifier(id)) throw new IllegalArgumentException("invalid mapping id");
        if (!"tcp".equals(protocol) && !"udp".equals(protocol)) {
            throw new IllegalArgumentException("invalid mapping protocol");
        }
        if (remotePort < 1 || remotePort > 65535) throw new IllegalArgumentException("invalid remote port");
        this.id = id;
        this.protocol = protocol;
        this.remotePort = remotePort;
    }

    public boolean udp() {
        return "udp".equals(protocol);
    }

    public static boolean validIdentifier(String value) {
        return value != null && value.matches("[A-Za-z0-9_-]{1,64}");
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof MappingSpec)) return false;
        MappingSpec mapping = (MappingSpec) other;
        return id.equals(mapping.id) && protocol.equals(mapping.protocol) && remotePort == mapping.remotePort;
    }

    @Override
    public int hashCode() {
        return (id.hashCode() * 31 + protocol.hashCode()) * 31 + remotePort;
    }

    @Override
    public String toString() {
        return id + ":" + protocol + ":" + remotePort;
    }
}
