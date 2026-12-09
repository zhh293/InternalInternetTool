package tunnel.quic.transport.quic;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoop;
import io.netty.channel.FixedRecvByteBufAllocator;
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
        return socket(runtime.loop);
    }

    /** 把 UDP socket 固定到指定 EventLoop，使连接内状态只在该线程修改。R09 */
    public ChannelFuture socket(EventLoop owner) {
        QuicClientCodecBuilder builder = QuicChannelAdapter.client(new QuicClientCodecBuilder(), limits)
                .sslContext(tls);
        Bootstrap bootstrap = new Bootstrap()
                .group(owner)
                .channel(NioDatagramChannel.class)
                .option(ChannelOption.SO_RCVBUF, 4 * 1024 * 1024)
                .option(ChannelOption.SO_SNDBUF, 4 * 1024 * 1024)
                .handler(builder.build());
        // Netty's datagram default is 2048; enlarge it only when QUIC packets can exceed that.
        if (limits.maxDatagram > 2048) {
            bootstrap.option(ChannelOption.RCVBUF_ALLOCATOR,
                    new FixedRecvByteBufAllocator(NettyServer.receiveBuffer(limits.maxDatagram)));
        }
        return bootstrap.bind(0);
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
