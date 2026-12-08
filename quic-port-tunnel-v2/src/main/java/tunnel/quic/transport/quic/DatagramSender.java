package tunnel.quic.transport.quic;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.quic.DatagramAdmission;
import io.netty.handler.codec.quic.QuicChannel;
import tunnel.quic.protocol.DatagramHeader;

/**
 * 把一份 UDP 载荷封装成 QUIC DATAGRAM 并提交给传输层。
 * 采用 pinned Netty 的 native 返回值判断接纳，因为默认写 promise 在队满时可能报成功。R06
 */
public final class DatagramSender {
    public enum Result {
        ACCEPTED,
        FULL,
        OVERSIZE,
        CLOSED,
        FAILED
    }

    private DatagramSender() {
    }

    public static Result send(QuicChannel channel, long streamId, ByteBuf payload, int negotiatedLimit) {
        if (!channel.eventLoop().inEventLoop()) throw new IllegalArgumentException("DATAGRAM must be sent on its event loop");
        int size = payload.readableBytes() + DatagramHeader.LENGTH;
        if (size > negotiatedLimit || size > QuicChannelAdapter.MAX_DATAGRAM) return Result.OVERSIZE;
        ByteBuf packet = channel.alloc().directBuffer(size, size);
        try {
            DatagramHeader.write(packet, streamId);
            packet.writeBytes(payload);
            DatagramAdmission.Result result = DatagramAdmission.send(channel, packet);
            switch (result) {
                case ACCEPTED:
                    return Result.ACCEPTED;
                case FULL:
                    return Result.FULL;
                case OVERSIZE:
                    return Result.OVERSIZE;
                case CLOSED:
                    return Result.CLOSED;
                default:
                    return Result.FAILED;
            }
        } finally {
            packet.release();
        }
    }
}
