package tunnel.quic;

import io.netty.buffer.*;
import io.netty.channel.*;
import io.netty.channel.embedded.EmbeddedChannel;
import tunnel.quic.protocol.Wire;
import tunnel.quic.core.spi.Invoker;
import java.util.*;
import java.util.concurrent.CompletableFuture;

public final class UnitTest {
    public static void main(String[] args) {
        fixtures();
        malformed();
        switchToRaw();
        prematureBytes();
        filters();
        tunnel.quic.core.BudgetTest.run();
        System.out.println("PASS fixtures, fragmented/coalesced frames, validation, raw handoff, SPI");
    }

    private static void fixtures() {
        EmbeddedChannel channel = new EmbeddedChannel(new Wire.Decoder(false));
        ByteBuf ping = Wire.encode(channel, Wire.Type.PING, Wire.object().put("seq", 1));
        check("5054010601000000097b22736571223a317d".equals(ByteBufUtil.hexDump(ping)));
        for (int i = 0; i < 8; i++) channel.writeInbound(ping.readRetainedSlice(1));
        check(channel.readInbound() == null);
        ByteBuf pending = Unpooled.wrappedBuffer(ping, Unpooled.wrappedBuffer(ByteBufUtil.decodeHexDump("5054010901000000027b7d")));
        channel.writeInbound(pending);
        check(((Wire.Frame) channel.readInbound()).number("seq") == 1);
        check(((Wire.Frame) channel.readInbound()).type == Wire.Type.OPEN_OK);
        check(channel.readInbound() == null);
        channel.finishAndReleaseAll();
        check(Wire.streamId("4611686018427387903") == Wire.MAX_STREAM_ID);
    }

    private static void malformed() {
        for (String hex : List.of("5054020901000000027b7d", "5054010902000000027b7d",
                "5054010901ffffffff", "505401ff01000000027b7d", "5054010901000000047b7d7b7d",
                "5054010901000000047b22ff7d")) {
            EmbeddedChannel channel = new EmbeddedChannel(new Wire.Decoder(false));
            boolean rejected = false;
            try { channel.writeInbound(Unpooled.wrappedBuffer(ByteBufUtil.decodeHexDump(hex))); }
            catch (RuntimeException error) { rejected = true; }
            check(rejected);
            channel.pipeline().remove(Wire.Decoder.class);
            channel.finishAndReleaseAll();
        }
    }

    private static void switchToRaw() {
        Wire.Decoder decoder = new Wire.Decoder(true);
        EmbeddedChannel channel = new EmbeddedChannel(decoder, new SimpleChannelInboundHandler<Wire.Frame>() {
            @Override protected void channelRead0(ChannelHandlerContext ctx, Wire.Frame frame) {
                check(frame.type == Wire.Type.OPEN_OK);
                ctx.pipeline().remove(decoder);
            }
        });
        channel.writeInbound(Unpooled.wrappedBuffer(ByteBufUtil.decodeHexDump("5054010901000000027b7d123456")));
        ByteBuf body = channel.readInbound();
        check("123456".equals(ByteBufUtil.hexDump(body)));
        body.release();
        check(channel.readInbound() == null);
        channel.finishAndReleaseAll();
    }

    private static void prematureBytes() {
        EmbeddedChannel channel = new EmbeddedChannel(new Wire.Decoder(true));
        ByteBuf open = Wire.encode(channel, Wire.Type.OPEN,
                Wire.object().put("streamId", "1").put("id", "website").put("protocol", "tcp"));
        open.writeByte(0);
        boolean rejected = false;
        try { channel.writeInbound(open); }
        catch (RuntimeException error) { rejected = true; }
        check(rejected);
        channel.finishAndReleaseAll();
    }

    private static void filters() {
        List<String> trace = new ArrayList<>();
        Invoker invoker = new Invoker(Map.of("b", 10, "a", 10), List.of(provider("b", trace), provider("a", trace)));
        String result = invoker.invoke(new Invoker.Context(Invoker.Operation.CONNECT, "fixture", "tester", null), () -> {
            trace.add("transport");
            return CompletableFuture.completedFuture("ok");
        }).toCompletableFuture().join();
        check(result.equals("ok") && trace.equals(List.of("a", "b", "transport")));
        new Invoker(Map.of("log", 1));
    }

    private static Invoker.FilterProvider provider(String name, List<String> trace) {
        return new Invoker.FilterProvider() {
            @Override public String name() { return name; }
            @Override public Invoker.Filter create() {
                return (operation, next) -> {
                    trace.add(name);
                    return next.get();
                };
            }
        };
    }

    private static void check(boolean condition) {
        if (!condition) throw new AssertionError();
    }
}

