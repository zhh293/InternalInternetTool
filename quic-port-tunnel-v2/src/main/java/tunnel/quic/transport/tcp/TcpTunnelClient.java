package tunnel.quic.transport.tcp;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoop;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.TunnelClient;
import tunnel.quic.transport.TunnelConnection;

import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** TCP/TLS 客户端终端：每次连接建立一条 TLS 长连接，内部 Mux 承载全部流。R01/R07 */
public final class TcpTunnelClient implements TunnelClient {
    private final Settings.Client config;
    private final SslContext tls;

    public TcpTunnelClient(Settings.Client config, Runtime runtime) throws Exception {
        this.config = config;
        this.tls = TcpTls.client(config.publicKey);
    }

    @Override
    public CompletionStage<TunnelConnection> connect(InetSocketAddress endpoint, EventLoop loop) {
        CompletableFuture<TunnelConnection> result = new CompletableFuture<>();
        Bootstrap bootstrap = new Bootstrap()
                .group(loop)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.WRITE_BUFFER_WATER_MARK,
                        new WriteBufferWaterMark(2 * 1024 * 1024, 8 * 1024 * 1024))
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, config.limits.openMillis)
                .handler(new ChannelInitializer<Channel>() {
                    @Override
                    protected void initChannel(Channel channel) {
                        SslHandler ssl = tls.newHandler(channel.alloc());
                        ssl.setHandshakeTimeoutMillis(config.limits.loginMillis);
                        channel.pipeline().addLast(ssl, new TcpFrame.Decoder(),
                                new TcpHandshake(config.limits, "client",
                                        result::complete, result::completeExceptionally));
                    }
                });
        ChannelFuture connecting = bootstrap.connect(endpoint);
        connecting.addListener(done -> {
            if (!done.isSuccess()) result.completeExceptionally(done.cause());
        });
        return result;
    }

    @Override
    public void close() {
        // 连接归 ClientSession 所有；TLS context 无需显式关闭。
    }
}
