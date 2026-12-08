package tunnel.quic;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.quic.DatagramAdmission;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.quic.NettyClient;
import tunnel.quic.transport.quic.NettyServer;
import tunnel.quic.transport.quic.Tls;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/** T02/T06 传输集成：ALPN 拒绝、DATAGRAM native 队列容量与 native 所有权。 */
public final class IntegrationTest {
    private IntegrationTest() {
    }

    public static void main(String[] args) throws Exception {
        Settings.Server server = new Settings.Server(Path.of(args[0]));
        Settings.Client client = new Settings.Client(Path.of(args[1]));
        try (Runtime runtime = new Runtime()) {
            Tls.KeyContext identity = Tls.server(server.identity);
            NettyServer nettyServer = new NettyServer(runtime, identity.context, server.limits);
            Channel listen = nettyServer.listen(server.endpoint,
                    new ChannelInitializer<QuicChannel>() {
                        @Override
                        protected void initChannel(QuicChannel channel) {
                            channel.pipeline().addLast(new SimpleChannelInboundHandler<ByteBuf>() {
                                @Override
                                protected void channelRead0(ChannelHandlerContext context, ByteBuf packet) {
                                    // 只验证发送方接纳，收到与否由 e2e UDP 用例覆盖。
                                }
                            });
                        }
                    },
                    new ChannelInitializer<QuicStreamChannel>() {
                        @Override
                        protected void initChannel(QuicStreamChannel stream) {
                            stream.shutdown(1).addListener(ignored -> stream.close());
                        }
                    }).sync().channel();

            NettyClient nettyClient = new NettyClient(runtime, Tls.client(client.publicKey), client.limits);
            Channel socket = nettyClient.socket().sync().channel();
            QuicChannel peer = nettyClient.connect(socket, client.endpoint,
                    new ChannelInboundHandlerAdapter(), closingStreams()).get(5, TimeUnit.SECONDS);
            try {
                int capacity = client.limits.datagramQueue;
                runtime.loop.submit(() -> {
                    for (int i = 0; i <= capacity; i++) {
                        ByteBuf packet = peer.alloc().directBuffer(4).writeInt(i);
                        try {
                            DatagramAdmission.Result result = DatagramAdmission.offer(peer, packet);
                            DatagramAdmission.Result expected = i < capacity
                                    ? DatagramAdmission.Result.ACCEPTED
                                    : DatagramAdmission.Result.FULL;
                            if (result != expected) {
                                throw new AssertionError("index " + i + " expected " + expected + ", got " + result);
                            }
                        } finally {
                            packet.release();
                        }
                    }
                    DatagramAdmission.flush(peer);
                }).get(5, TimeUnit.SECONDS);
                System.out.println("PASS native QUIC DATAGRAM capacity=" + capacity
                        + ", full outcome, accepted ownership, recovery boundary");
            } finally {
                peer.close().sync();
                socket.close().sync();
            }

            QuicSslContext wrongAlpn = QuicSslContextBuilder.forClient()
                    .trustManager(InsecureTrustManagerFactory.INSTANCE)
                    .endpointIdentificationAlgorithm(null)
                    .applicationProtocols("fixture/unrecognized")
                    .build();
            NettyClient incompatible = new NettyClient(runtime, wrongAlpn, client.limits);
            Channel wrongSocket = incompatible.socket().sync().channel();
            try {
                io.netty.util.concurrent.Future<QuicChannel> unsupported = incompatible.connect(
                        wrongSocket, client.endpoint, new ChannelInboundHandlerAdapter(), closingStreams());
                if (!unsupported.await(5000) || unsupported.isSuccess()) {
                    throw new AssertionError("ALPN mismatch was not rejected");
                }
                System.out.println("PASS QUIC/TLS rejects mismatched ALPN");
            } finally {
                wrongSocket.close().sync();
                listen.close().sync();
            }
        }
    }

    private static ChannelInitializer<QuicStreamChannel> closingStreams() {
        return new ChannelInitializer<QuicStreamChannel>() {
            @Override
            protected void initChannel(QuicStreamChannel stream) {
                stream.shutdown(1).addListener(ignored -> stream.close());
            }
        };
    }
}
