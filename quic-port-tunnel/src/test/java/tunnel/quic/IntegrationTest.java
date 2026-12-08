package tunnel.quic;

import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.handler.codec.quic.*;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.quic.Transport;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

public final class IntegrationTest {
    private IntegrationTest() {}

    public static void main(String[] args) throws Exception {
        Settings.Server server = new Settings.Server(Path.of(args[0]));
        Settings.Client client = new Settings.Client(Path.of(args[1]));
        CompletableFuture<List<Integer>> received = new CompletableFuture<>();
        try (Transport transport = new Transport()) {
            Channel serverSocket = transport.listen(server, Transport.serverTls(server.identity),
                    new ChannelInitializer<QuicChannel>() {
                        @Override protected void initChannel(QuicChannel channel) {
                            channel.pipeline().addLast(new SimpleChannelInboundHandler<ByteBuf>() {
                                final List<Integer> sequences = new ArrayList<>();
                                @Override protected void channelRead0(ChannelHandlerContext ctx, ByteBuf packet) {
                                    sequences.add(packet.readInt());
                                    if (sequences.size() == Transport.DATAGRAM_QUEUE + 1) {
                                        received.complete(List.copyOf(sequences));
                                    }
                                }
                            });
                        }
                    }, unusedStream()).sync().channel();
            Channel clientSocket = transport.clientSocket(client, Transport.clientTls(client.publicKey)).sync().channel();
            QuicSslContext wrongAlpn = QuicSslContextBuilder.forClient()
                    .trustManager(server.identity.resolveSibling("cert.pem").toFile())
                    .endpointIdentificationAlgorithm(null).applicationProtocols("fixture/unrecognized").build();
            Channel incompatible = transport.clientSocket(client, wrongAlpn).sync().channel();
            try {
                io.netty.util.concurrent.Future<QuicChannel> unsupported =
                        transport.connect(incompatible, client.endpoint, new ChannelInboundHandlerAdapter(), unusedStream());
                if (!unsupported.await(5000) || unsupported.isSuccess()) throw new AssertionError("ALPN was not rejected");
                System.out.println("PASS QUIC/TLS rejects mismatched ALPN");
            } finally { incompatible.close().sync(); }
            QuicChannel peer = transport.connect(clientSocket, client.endpoint,
                    new ChannelInboundHandlerAdapter(), unusedStream()).get(5, TimeUnit.SECONDS);
            try {
                int capacity = Transport.DATAGRAM_QUEUE;
                transport.loop.submit(() -> {
                    for (int i = 0; i <= capacity; i++) {
                        ByteBuf packet = peer.alloc().directBuffer(4).writeInt(i);
                        try {
                            DatagramAdmission.Result result = DatagramAdmission.offer(peer, packet);
                            DatagramAdmission.Result expected = i < capacity
                                    ? DatagramAdmission.Result.ACCEPTED : DatagramAdmission.Result.FULL;
                            if (result != expected) throw new AssertionError("index " + i + " expected " + expected + ", got " + result);
                        } finally { packet.release(); }
                    }
                    DatagramAdmission.flush(peer);
                }).get(5, TimeUnit.SECONDS);
                Thread.sleep(200);
                transport.loop.submit(() -> {
                    ByteBuf packet = peer.alloc().directBuffer(4).writeInt(capacity + 1);
                    try {
                        if (DatagramAdmission.send(peer, packet) != DatagramAdmission.Result.ACCEPTED) {
                            throw new AssertionError("DATAGRAM admission did not recover");
                        }
                    } finally { packet.release(); }
                }).get(5, TimeUnit.SECONDS);
                List<Integer> sequences = received.get(5, TimeUnit.SECONDS);
                Set<Integer> expected = new HashSet<>();
                for (int i = 0; i < capacity; i++) expected.add(i);
                expected.add(capacity + 1);
                if (!expected.equals(new HashSet<>(sequences))) throw new AssertionError(sequences);
                System.out.println("PASS native QUIC DATAGRAM capacity=" + capacity
                        + ", full outcome, accepted payload ownership, recovery, no replay of rejected sequence");
            } finally {
                peer.close().sync();
                clientSocket.close().sync();
                serverSocket.close().sync();
            }
        }
    }

    private static ChannelInitializer<QuicStreamChannel> unusedStream() {
        return new ChannelInitializer<QuicStreamChannel>() {
            @Override protected void initChannel(QuicStreamChannel channel) { channel.close(); }
        };
    }
}

