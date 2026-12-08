package tunnel.quic.transport.quic;

import io.netty.channel.FixedRecvByteBufAllocator;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.handler.codec.quic.QuicClientCodecBuilder;
import io.netty.handler.codec.quic.QuicCodecBuilder;
import io.netty.handler.codec.quic.QuicServerCodecBuilder;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamType;
import tunnel.quic.bootstrap.Settings;

/** QUIC 连接/子流的统一参数与半关闭适配。R04/R05 */
public final class QuicChannelAdapter {
    public static final int MAX_DATAGRAM = 1350;
    public static final int STREAM_WINDOW = 128 * 1024;
    public static final int CONNECTION_WINDOW = 4 * 1024 * 1024;

    private QuicChannelAdapter() {
    }

    public static QuicServerCodecBuilder server(QuicServerCodecBuilder builder, Settings.Limits limits) {
        return configure(builder, limits);
    }

    public static QuicClientCodecBuilder client(QuicClientCodecBuilder builder, Settings.Limits limits) {
        return configure(builder, limits);
    }

    private static <B extends QuicCodecBuilder<B>> B configure(B builder, Settings.Limits limits) {
        builder.version(1)
                .maxIdleTimeout(Math.max(15000, limits.deadMillis + 3000L), java.util.concurrent.TimeUnit.MILLISECONDS)
                .initialMaxData(CONNECTION_WINDOW)
                .initialMaxStreamDataBidirectionalLocal(STREAM_WINDOW)
                .initialMaxStreamDataBidirectionalRemote(STREAM_WINDOW)
                .initialMaxStreamsBidirectional(1L + limits.tcp + limits.udp)
                .initialMaxStreamsUnidirectional(0)
                .maxRecvUdpPayloadSize(MAX_DATAGRAM)
                .maxSendUdpPayloadSize(MAX_DATAGRAM);
        if (limits.datagram) builder.datagram(limits.datagramQueue, limits.datagramQueue);
        return builder;
    }

    public static void stream(QuicStreamChannel channel, Settings.Limits limits, boolean autoRead) {
        int chunk = limits.tcpChunk;
        channel.config()
                .setReadFrames(false)
                .setAllowHalfClosure(true)
                .setWriteBufferWaterMark(waterMark(chunk))
                .setRecvByteBufAllocator(new FixedRecvByteBufAllocator(chunk).maxMessagesPerRead(1))
                .setAutoRead(autoRead);
    }

    public static WriteBufferWaterMark waterMark(int chunk) {
        return new WriteBufferWaterMark(chunk, 4 * chunk);
    }

    public static boolean isBidirectional(QuicStreamChannel stream) {
        return stream.type() == QuicStreamType.BIDIRECTIONAL;
    }
}
