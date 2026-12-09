package tunnel.quic.transport.quic;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoop;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicStreamChannel;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.TunnelClient;
import tunnel.quic.transport.TunnelConnection;

import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** QUIC 客户端终端：负责创建 UDP socket 和 QuicChannel。R01/R07/R09 */
public final class QuicTunnelClient implements TunnelClient {
    private final Settings.Client config;
    private final NettyClient netty;
    private final QuicSslContext tls;

    public QuicTunnelClient(Settings.Client config, Runtime runtime) throws Exception {
        this.config = config;
        this.tls = Tls.client(config.publicKey);
        this.netty = new NettyClient(runtime, tls, config.limits);
    }

    @Override
    public CompletionStage<TunnelConnection> connect(InetSocketAddress endpoint, EventLoop loop) {
        CompletableFuture<TunnelConnection> result = new CompletableFuture<>();
        ChannelFuture bind = netty.socket(loop);
        bind.addListener(bound -> {
            if (!bound.isSuccess()) {
                result.completeExceptionally(bound.cause());
                return;
            }
            Channel socket = bind.channel();
            QuicTunnelConnection[] holder = new QuicTunnelConnection[1];
            io.netty.util.concurrent.Future<QuicChannel> connecting = netty.connect(socket, endpoint,
                    new ChannelInboundHandlerAdapter(),
                    new ChannelInitializer<QuicStreamChannel>() {
                        @Override
                        protected void initChannel(QuicStreamChannel stream) {
                            QuicTunnelConnection connection = holder[0];
                            if (connection == null) stream.shutdown(1).addListener(ignored -> stream.close());
                            else connection.onStream(stream);
                        }
                    });
            connecting.addListener(done -> {
                if (!done.isSuccess()) {
                    socket.close();
                    result.completeExceptionally(done.cause());
                    return;
                }
                QuicTunnelConnection connection = new QuicTunnelConnection((QuicChannel) done.getNow(), config.limits, "client");
                holder[0] = connection;
                result.complete(connection);
            });
        });
        return result;
    }

    @Override
    public void close() {
        // QUIC 连接归 ClientSession 所有；Runtime/EventLoop 由进程关闭。
    }
}
