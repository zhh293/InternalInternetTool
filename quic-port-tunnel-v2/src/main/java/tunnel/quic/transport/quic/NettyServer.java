package tunnel.quic.transport.quic;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicServerCodecBuilder;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicStreamChannel;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;

import java.net.InetSocketAddress;

/** 服务端 QUIC 终端。只负责建链和把连接/子流交给会话层。R01 */
public final class NettyServer {
    private final Runtime runtime;
    private final QuicSslContext tls;
    private final Settings.Limits limits;

    public NettyServer(Runtime runtime, QuicSslContext tls, Settings.Limits limits) {
        this.runtime = runtime;
        this.tls = tls;
        this.limits = limits;
    }

    public ChannelFuture listen(InetSocketAddress endpoint,
                                ChannelInitializer<QuicChannel> connections,
                                ChannelInitializer<QuicStreamChannel> streams) {
        QuicServerCodecBuilder builder = QuicChannelAdapter.server(new QuicServerCodecBuilder(), limits)
                .sslContext(tls)
                .tokenHandler(new RetryTokens())
                .handler(connections)
                .streamHandler(streams);
        return new Bootstrap()
                .group(runtime.group)
                .channel(NioDatagramChannel.class)
                .option(ChannelOption.SO_RCVBUF, 4 * 1024 * 1024)
                .option(ChannelOption.SO_SNDBUF, 4 * 1024 * 1024)
                .handler(builder.build())
                .bind(endpoint);
    }
}
