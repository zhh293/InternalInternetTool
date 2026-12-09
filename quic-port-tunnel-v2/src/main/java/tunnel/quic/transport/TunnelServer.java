package tunnel.quic.transport;

import io.netty.channel.ChannelFuture;

import java.net.InetSocketAddress;
import java.util.function.Consumer;

/** 服务端传输终端：QUIC 为 UDP 监听器，TCP/TLS 为 TCP 监听器。 */
public interface TunnelServer extends AutoCloseable {
    ChannelFuture listen(InetSocketAddress endpoint, Consumer<TunnelConnection> acceptor);

    @Override
    void close();
}
