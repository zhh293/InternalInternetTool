package tunnel.quic;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ReferenceCountUtil;
import tunnel.quic.core.spi.Filter;
import tunnel.quic.core.spi.FilterProvider;
import tunnel.quic.core.spi.Invoker;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.ControlMessage;
import tunnel.quic.protocol.DatagramHeader;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.protocol.MappingSpec;
import tunnel.quic.protocol.Open;
import tunnel.quic.protocol.OpenResult;

import tunnel.quic.bootstrap.Settings;
import tunnel.quic.server.session.SessionRegistry;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

/** T01/T02/T09 单元验收。 */
public final class UnitTest {
    public static void main(String[] args) throws Exception {
        fixtures();
        malformed();
        rawHandoff();
        prematureOpenBytes();
        datagramHeader();
        filters();
        settingsAndRegistry();
        System.out.println("PASS codec fixtures, framing, malformed input, raw handoff, DATAGRAM header, SPI,"
                + " multi-connection settings and session limits");
    }

    private static void settingsAndRegistry() throws Exception {
        Path dir = Files.createTempDirectory("unit-settings");
        Files.writeString(dir.resolve("token"), "secret");
        Path clientFile = dir.resolve("client.yml");
        Files.writeString(clientFile, "server:\n"
                + "  endpoint: 127.0.0.1:7443\n"
                + "  trustedPublicKeyFile: public.pem\n"
                + "  clientId: office\n"
                + "  credentialFile: token\n"
                + "  connections: 3\n"
                + "mappings:\n"
                + "  - id: website\n"
                + "    protocol: tcp\n"
                + "    remotePort: 18080\n"
                + "    localAddress: 127.0.0.1:8080\n");
        Settings.Client client = new Settings.Client(clientFile);
        check(client.connections == 3);
        check(client.ioThreads() == 3);
        check(client.limits.sessionsPerClient == 1);
        check(client.limits.maxDatagram == 1350);
        check(client.limits.tcpChunk == 16384);
        check(client.transport == Settings.Transport.QUIC);
        Files.writeString(clientFile, "transport: TCP\n"
                + Files.readString(clientFile));
        check(new Settings.Client(clientFile).transport == Settings.Transport.TCP);
        Path serverFile = dir.resolve("server.yml");
        Files.writeString(serverFile, "listen: 127.0.0.1:7443\n"
                + "bindAddress: 127.0.0.1\n"
                + "identityFile: identity.p12\n"
                + "clients:\n"
                + "  office:\n"
                + "    credentialFile: token\n"
                + "    protocols: [tcp]\n"
                + "    ports: [18080]\n"
                + "limits:\n"
                + "  sessionsPerClient: 4\n"
                + "  ioThreads: 2\n"
                + "  maxDatagram: 16384\n"
                + "  tcpChunk: 65536\n");
        Settings.Server server = new Settings.Server(serverFile);
        check(server.limits.sessionsPerClient == 4);
        check(server.ioThreads() == 2);
        check(server.limits.maxDatagram == 16384);
        check(server.limits.tcpChunk == 65536);
        check(server.transport == Settings.Transport.QUIC);
        Files.writeString(serverFile, "transport: tcp\n"
                + Files.readString(serverFile));
        check(new Settings.Server(serverFile).transport == Settings.Transport.TCP);

        SessionRegistry registry = new SessionRegistry(3);
        check(registry.register("office", null));
        check(registry.register("office", null));
        check(registry.register("office", null));
        check(!registry.register("office", null));
        check(registry.size() == 3 && registry.clientCount() == 1);
        registry.remove("office", null);
        check(registry.size() == 2);
        check(registry.sessions("office").size() == 2);
        registry.remove("office", null);
        registry.remove("office", null);
        check(registry.size() == 0 && registry.clientCount() == 0);
        Files.deleteIfExists(serverFile);
        Files.deleteIfExists(clientFile);
        Files.deleteIfExists(dir.resolve("token"));
        Files.deleteIfExists(dir);
    }

    private static void fixtures() {
        EmbeddedChannel channel = new EmbeddedChannel(new Codec.Decoder(Codec.Scope.CONTROL));
        ByteBuf ping = Codec.encodeControl(channel.alloc(), ControlMessage.ping(1));
        check("5054010601000000097b22736571223a317d".equals(ByteBufUtil.hexDump(ping)));
        int total = ping.readableBytes();
        for (int i = 0; i < total - 1; i++) channel.writeInbound(ping.readRetainedSlice(1));
        check(channel.readInbound() == null);
        channel.writeInbound(ping.readRetainedSlice(1));
        check(((ControlMessage) channel.readInbound()).seq == 1);
        check(channel.readInbound() == null);
        ByteBuf coalesced = Unpooled.wrappedBuffer(
                Codec.encodeControl(channel.alloc(), ControlMessage.ping(1)),
                Codec.encodeControl(channel.alloc(), ControlMessage.pong(7)));
        channel.writeInbound(coalesced);
        check(((ControlMessage) channel.readInbound()).seq == 1);
        check(((ControlMessage) channel.readInbound()).seq == 7);
        check(channel.readInbound() == null);
        channel.finishAndReleaseAll();
        ping.release();
        check(Codec.streamId("4611686018427387903") == Codec.MAX_STREAM_ID_VALUE);

        EmbeddedChannel openOk = new EmbeddedChannel(new Codec.Decoder(Codec.Scope.HANDSHAKE));
        ByteBuf encoded = Codec.encodeOpenResult(openOk.alloc(), OpenResult.ok());
        check("5054010901000000027b7d".equals(ByteBufUtil.hexDump(encoded)));
        openOk.writeInbound(encoded);
        check(((OpenResult) openOk.readInbound()).ok);
        openOk.finishAndReleaseAll();

        new MappingSpec("website", "tcp", 18080);
        new MappingSpec("dns", "udp", 1053);
        new Open(1, "website", "tcp");
    }

    private static void malformed() {
        List<String> cases = List.of(
                "5054020901000000027b7d",       // version
                "5054010902000000027b7d",       // serializer
                "5054010900000000027b7d",       // zero body
                "5054010901ffffffff",           // huge body
                "505401ff01000000027b7d",       // unknown type
                "5054010901000000047b7d7b7d",   // trailing JSON
                "5054010901000000047b22ff7d",   // invalid UTF-8
                "5054010901000000037b7d7d"      // unknown field / malformed object
        );
        for (String hex : cases) {
            EmbeddedChannel channel = new EmbeddedChannel(new Codec.Decoder(Codec.Scope.CONTROL));
            boolean rejected = false;
            try {
                channel.writeInbound(Unpooled.wrappedBuffer(ByteBufUtil.decodeHexDump(hex)));
                channel.finish();
            } catch (RuntimeException error) {
                rejected = true;
            }
            check(rejected);
            try {
                channel.finishAndReleaseAll();
            } catch (RuntimeException ignored) {
                // 解码器关闭时对残留半帧的拒绝也是预期行为。
            }
        }
        // 控制解码器拒绝握手消息，握手解码器拒绝控制消息。
        EmbeddedChannel control = new EmbeddedChannel(new Codec.Decoder(Codec.Scope.CONTROL));
        boolean rejectedControl = false;
        try {
            control.writeInbound(Unpooled.wrappedBuffer(ByteBufUtil.decodeHexDump("5054010901000000027b7d")));
        } catch (RuntimeException error) {
            rejectedControl = true;
        }
        check(rejectedControl);
        control.finishAndReleaseAll();

        EmbeddedChannel handshake = new EmbeddedChannel(new Codec.Decoder(Codec.Scope.HANDSHAKE));
        boolean rejectedHandshake = false;
        try {
            handshake.writeInbound(Unpooled.wrappedBuffer(ByteBufUtil.decodeHexDump(
                    "5054010601000000097b22736571223a317d")));
        } catch (RuntimeException error) {
            rejectedHandshake = true;
        }
        check(rejectedHandshake);
        handshake.finishAndReleaseAll();
    }

    private static void rawHandoff() {
        Codec.Decoder decoder = new Codec.Decoder(Codec.Scope.HANDSHAKE);
        final String[] raw = new String[1];
        final boolean[] seen = new boolean[1];
        EmbeddedChannel channel = new EmbeddedChannel(decoder, new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext context, Object message) {
                if (message instanceof OpenResult) {
                    seen[0] = ((OpenResult) message).ok;
                    context.pipeline().remove(decoder);
                    ReferenceCountUtil.release(message);
                } else if (message instanceof ByteBuf) {
                    raw[0] = ByteBufUtil.hexDump((ByteBuf) message);
                    ReferenceCountUtil.release(message);
                } else {
                    ReferenceCountUtil.release(message);
                }
            }
        });
        ByteBuf packet = Unpooled.wrappedBuffer(ByteBufUtil.decodeHexDump(
                "5054010901000000027b7d123456"));
        channel.writeInbound(packet);
        check(seen[0]);
        check("123456".equals(raw[0]));
        check(channel.readInbound() == null);
        channel.finishAndReleaseAll();
    }

    private static void prematureOpenBytes() {
        EmbeddedChannel channel = new EmbeddedChannel(new Codec.Decoder(Codec.Scope.HANDSHAKE));
        ByteBuf open = Codec.encodeOpen(channel.alloc(), new Open(1, "website", "tcp"));
        open.writeByte(0);
        boolean rejected = false;
        try {
            channel.writeInbound(open);
        } catch (RuntimeException error) {
            rejected = true;
        }
        check(rejected);
        channel.finishAndReleaseAll();
    }

    private static void datagramHeader() {
        ByteBuf packet = Unpooled.buffer();
        DatagramHeader.write(packet, 1);
        check("0000000000000001".equals(ByteBufUtil.hexDump(packet)));
        check(DatagramHeader.read(packet) == 1);
        check(!packet.isReadable());
        packet.release();
        boolean shortRejected = false;
        ByteBuf shortPacket = Unpooled.buffer(4).writeInt(1);
        try {
            DatagramHeader.read(shortPacket);
        } catch (IllegalArgumentException error) {
            shortRejected = true;
        }
        check(shortRejected);
        shortPacket.release();
    }

    private static void filters() {
        List<String> trace = new ArrayList<>();
        FilterProvider first = provider("a", trace);
        FilterProvider second = provider("b", trace);
        Map<String, Integer> enabled = new HashMap<>();
        enabled.put("a", 2);
        enabled.put("b", 1);
        Invoker invoker = new Invoker(enabled, List.of(first, second));
        String result = invoker.invoke(new Invoker.Context(Invoker.Operation.LISTEN, "x", "c", "s"),
                () -> {
                    trace.add("terminal");
                    return CompletableFuture.completedFuture("ok");
                }).toCompletableFuture().join();
        check("ok".equals(result));
        check(trace.equals(List.of("b", "a", "terminal")));

        boolean duplicate = false;
        try {
            new Invoker(enabled, List.of(provider("a", trace), provider("a", trace)));
        } catch (IllegalArgumentException error) {
            duplicate = true;
        }
        check(duplicate);

        boolean unknown = false;
        try {
            Map<String, Integer> bad = new HashMap<>();
            bad.put("missing", 1);
            new Invoker(bad, List.of(first));
        } catch (IllegalArgumentException error) {
            unknown = true;
        }
        check(unknown);

        Filter twice = new Filter() {
            @Override
            public CompletionStage<?> invoke(Invoker.Context context, java.util.function.Supplier<CompletionStage<?>> next) {
                next.get();
                return next.get();
            }
        };
        Invoker bad = new Invoker(Map.of("twice", 1), List.of(new FilterProvider() {
            @Override public String name() { return "twice"; }
            @Override public Filter create() { return twice; }
        }));
        boolean doubleCall = false;
        try {
            bad.invoke(new Invoker.Context(Invoker.Operation.CONNECT, "x", "c", null),
                    () -> CompletableFuture.completedFuture(null)).toCompletableFuture().get();
        } catch (ExecutionException error) {
            doubleCall = true;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
        check(doubleCall);
    }

    private static FilterProvider provider(String name, List<String> trace) {
        return new FilterProvider() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public Filter create() {
                return (context, next) -> {
                    trace.add(name);
                    return next.get();
                };
            }
        };
    }

    private static void check(boolean condition) {
        if (!condition) throw new AssertionError("unit check failed");
    }
}
