package tunnel.quic.protocol;

import io.netty.buffer.ByteBuf;

/** QUIC DATAGRAM 的固定 8 字节 streamId 头。R06 */
public final class DatagramHeader {
    public static final int LENGTH = 8;

    private DatagramHeader() {
    }

    public static void write(ByteBuf packet, long streamId) {
        if (streamId < 0 || streamId > Codec.MAX_STREAM_ID_VALUE) throw new IllegalArgumentException("invalid stream id");
        packet.writeLong(streamId);
    }

    public static long read(ByteBuf packet) {
        if (packet.readableBytes() < LENGTH) throw new IllegalArgumentException("short datagram header");
        return packet.readLong();
    }
}
