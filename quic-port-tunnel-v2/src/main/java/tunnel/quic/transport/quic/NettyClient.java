package tunnel.quic.transport.quic;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicClientCodecBuilder;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.util.concurrent.Future;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;

import java.net.InetSocketAddress;

/** 客户端 QUIC 终端。每次重连创建新的 UDP socket 和 QuicChannel。R01/R07 */
public final class NettyClient {
    private final Runtime runtime;
    private final QuicSslContext tls;
    private final Settings.Limits limits;

    public NettyClient(Runtime runtime, QuicSslContext tls, Settings.Limits limits) {
        this.runtime = runtime;
        this.tls = tls;
        this.limits = limits;
    }

    public ChannelFuture socket() {
        QuicClientCodecBuilder builder = QuicChannelAdapter.client(new QuicClientCodecBuilder(), limits)
                .sslContext(tls);
        return new Bootstrap()
                .group(runtime.group)
                .channel(NioDatagramChannel.class)
                .option(ChannelOption.SO_RCVBUF, 4 * 1024 * 1024)
                .option(ChannelOption.SO_SNDBUF, 4 * 1024 * 1024)
                .handler(builder.build())
                .bind(0);
    }

    public Future<QuicChannel> connect(Channel socket, InetSocketAddress endpoint,
                                       ChannelHandler connection, ChannelInitializer<QuicStreamChannel> streams) {
        return QuicChannel.newBootstrap(socket)
                .remoteAddress(endpoint)
                .handler(connection)
                .streamHandler(streams)
                .connect();
    }
}
