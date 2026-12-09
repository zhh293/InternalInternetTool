package tunnel.quic.transport;

import io.netty.channel.EventLoop;

import java.net.InetSocketAddress;
import java.util.concurrent.CompletionStage;

/** 客户端传输终端：QUIC 为 UDP + QuicChannel，TCP/TLS 为一条 TLS 连接。 */
public interface TunnelClient extends AutoCloseable {
    CompletionStage<TunnelConnection> connect(InetSocketAddress endpoint, EventLoop loop);

    @Override
    void close();
}
