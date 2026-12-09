package tunnel.quic.transport.tcp;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.TunnelConnection;
import tunnel.quic.transport.TunnelServer;

import java.net.InetSocketAddress;
import java.util.function.Consumer;

/** TCP/TLS 服务端终端：一个 TLS 监听器，每条连接内部 Mux 承载多条逻辑流。R01/R09 */
public final class TcpTunnelServer implements TunnelServer {
    private final Runtime runtime;
    private final Settings.Limits limits;
    private final SslContext tls;
    private volatile Channel listener;

    public TcpTunnelServer(Settings.Server config, Runtime runtime) throws Exception {
        this.runtime = runtime;
        this.limits = config.limits;
        this.tls = TcpTls.server(config.identity);
    }

    @Override
    public ChannelFuture listen(InetSocketAddress endpoint, Consumer<TunnelConnection> acceptor) {
        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(runtime.group)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK,
                        new WriteBufferWaterMark(2 * 1024 * 1024, 8 * 1024 * 1024))
                .childHandler(new ChannelInitializer<Channel>() {
                    @Override
                    protected void initChannel(Channel channel) {
                        SslHandler ssl = tls.newHandler(channel.alloc());
                        ssl.setHandshakeTimeoutMillis(limits.loginMillis);
                        channel.pipeline().addLast(ssl, new TcpFrame.Decoder(),
                                new TcpHandshake(limits, "server", connection -> acceptor.accept(connection), null));
                    }
                });
        ChannelFuture bind = bootstrap.bind(endpoint);
        listener = bind.channel();
        return bind;
    }

    @Override
    public void close() {
        Channel current = listener;
        if (current != null) current.close();
    }
}
