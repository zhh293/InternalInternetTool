package tunnel.quic.transport;

import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.quic.QuicTunnelClient;
import tunnel.quic.transport.quic.QuicTunnelServer;
import tunnel.quic.transport.tcp.TcpTunnelClient;
import tunnel.quic.transport.tcp.TcpTunnelServer;

/**
 * 传输策略工厂：按配置返回 QUIC 或 TCP/TLS 的 TunnelClient/TunnelServer。
 * 会话、MUX、访客层只依赖 transport 包中的接口。R01
 */
public final class TunnelTransports {
    private TunnelTransports() {
    }

    public static TunnelClient client(Settings.Client config, Runtime runtime) throws Exception {
        switch (config.transport) {
            case TCP:
                return new TcpTunnelClient(config, runtime);
            case QUIC:
            default:
                return new QuicTunnelClient(config, runtime);
        }
    }

    public static TunnelServer server(Settings.Server config, Runtime runtime) throws Exception {
        switch (config.transport) {
            case TCP:
                return new TcpTunnelServer(config, runtime);
            case QUIC:
            default:
                return new QuicTunnelServer(config, runtime);
        }
    }
}
