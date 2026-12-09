package tunnel.quic.transport.quic;

import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.util.AttributeKey;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.TunnelConnection;
import tunnel.quic.transport.TunnelServer;

import java.net.InetSocketAddress;
import java.util.function.Consumer;

/** QUIC 服务端终端：一个监听器接受多条 QuicChannel。R01/R09 */
public final class QuicTunnelServer implements TunnelServer {
    private static final AttributeKey<QuicTunnelConnection> CONNECTION =
            AttributeKey.valueOf(QuicTunnelServer.class, "connection");
    private final NettyServer netty;

    public QuicTunnelServer(Settings.Server config, Runtime runtime) throws Exception {
        Tls.KeyContext identity = Tls.server(config.identity);
        this.netty = new NettyServer(runtime, identity.context, config.limits);
    }

    @Override
    public ChannelFuture listen(InetSocketAddress endpoint, Consumer<TunnelConnection> acceptor) {
        return netty.listen(endpoint,
                new ChannelInitializer<QuicChannel>() {
                    @Override
                    protected void initChannel(QuicChannel channel) {
                        QuicTunnelConnection connection = new QuicTunnelConnection(channel, netty.limits(), "server");
                        channel.attr(CONNECTION).set(connection);
                        acceptor.accept(connection);
                    }
                },
                new ChannelInitializer<QuicStreamChannel>() {
                    @Override
                    protected void initChannel(QuicStreamChannel stream) {
                        QuicTunnelConnection connection = stream.parent().attr(CONNECTION).get();
                        if (connection == null) stream.shutdown(1).addListener(ignored -> stream.close());
                        else connection.onStream(stream);
                    }
                });
    }

    @Override
    public void close() {
        netty.close();
    }
}
