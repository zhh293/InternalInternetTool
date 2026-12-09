package tunnel.quic.transport.quic;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoop;
import io.netty.channel.FixedRecvByteBufAllocator;
import io.netty.channel.socket.nio.NioChannelOption;
import io.netty.channel.socket.nio.NioDatagramChannel;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicServerCodecBuilder;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicStreamChannel;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketOption;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.List;

/** 服务端 QUIC 终端。只负责建链和把连接/子流交给会话层。R01/R09 */
public final class NettyServer {
    private static final ChannelOption<Boolean> SO_REUSEPORT = reusePortOption();
    private final Runtime runtime;
    private final QuicSslContext tls;
    private final Settings.Limits limits;
    private final List<ChannelFuture> listeners = new ArrayList<>();

    public NettyServer(Runtime runtime, QuicSslContext tls, Settings.Limits limits) {
        this.runtime = runtime;
        this.tls = tls;
        this.limits = limits;
    }

    public ChannelFuture listen(InetSocketAddress endpoint,
                                ChannelInitializer<QuicChannel> connections,
                                ChannelInitializer<QuicStreamChannel> streams) {
        int count = Math.max(1, limits.ioThreads);
        if (count > 1 && SO_REUSEPORT == null) {
            throw new IllegalStateException("server ioThreads > 1 requires SO_REUSEPORT support");
        }
        List<ChannelFuture> binds = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            EventLoop loop = runtime.nextLoop();
            Bootstrap bootstrap = new Bootstrap()
                    .group(loop)
                    .channel(NioDatagramChannel.class)
                    .option(ChannelOption.SO_RCVBUF, 4 * 1024 * 1024)
                    .option(ChannelOption.SO_SNDBUF, 4 * 1024 * 1024)
                    .handler(builder(connections, streams).build());
            // Netty's datagram default is 2048; enlarge it only when QUIC packets can exceed that.
            if (limits.maxDatagram > 2048) {
                bootstrap.option(ChannelOption.RCVBUF_ALLOCATOR,
                        new FixedRecvByteBufAllocator(receiveBuffer(limits.maxDatagram)));
            }
            if (count > 1) bootstrap.option(SO_REUSEPORT, true);
            binds.add(bootstrap.bind(endpoint));
        }
        for (ChannelFuture bind : binds) bind.awaitUninterruptibly();
        listeners.addAll(binds);
        ChannelFuture first = binds.get(0);
        for (ChannelFuture bind : binds) {
            if (!bind.isSuccess()) {
                for (ChannelFuture other : binds) {
                    if (other.channel() != null) other.channel().close();
                }
                throw new IllegalStateException("failed to bind QUIC listener", bind.cause());
            }
        }
        System.out.println("server=LISTENING listeners=" + count);
        return first;
    }

    private QuicServerCodecBuilder builder(ChannelInitializer<QuicChannel> connections,
                                           ChannelInitializer<QuicStreamChannel> streams) {
        return QuicChannelAdapter.server(new QuicServerCodecBuilder(), limits)
                .sslContext(tls)
                .tokenHandler(new RetryTokens())
                .handler(connections)
                .streamHandler(streams);
    }

    public Settings.Limits limits() {
        return limits;
    }

    public void close() {
        for (ChannelFuture listener : listeners) {
            if (listener.channel() != null) listener.channel().close();
        }
        listeners.clear();
    }

    /** QUIC/UDP datagrams may exceed the configured payload by a small margin. */
    static int receiveBuffer(int maxDatagram) {
        return Math.max(2048, maxDatagram + 512);
    }

    @SuppressWarnings("unchecked")
    private static ChannelOption<Boolean> reusePortOption() {
        try (DatagramChannel channel = DatagramChannel.open()) {
            for (SocketOption<?> option : channel.supportedOptions()) {
                if ("SO_REUSEPORT".equals(option.name()) && option.type() == Boolean.class) {
                    return NioChannelOption.of((SocketOption<Boolean>) option);
                }
            }
        } catch (IOException ignored) {
            // Unsupported JDK; ioThreads > 1 will report a clear error.
        }
        return null;
    }
}
