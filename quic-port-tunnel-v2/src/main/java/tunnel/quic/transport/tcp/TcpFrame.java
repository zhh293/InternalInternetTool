package tunnel.quic.transport.tcp;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;

/**
 * TCP/TLS 长连接内部 Mux 帧。9 字节固定头：int streamId + byte type + int length。
 * OPEN 通知对端新流，DATA 承载流数据，FIN/CLOSE 对应半关闭/终止，DATAGRAM 承载 UDP 载荷。
 */
final class TcpFrame {
    static final int OPEN = 1;
    static final int DATA = 2;
    static final int FIN = 3;
    static final int CLOSE = 4;
    static final int DATAGRAM = 5;

    static final int HEADER = 9;
    static final int MAX_PAYLOAD = 4 * 1024 * 1024;

    final long streamId;
    final int type;
    ByteBuf payload;

    private TcpFrame(long streamId, int type, ByteBuf payload) {
        this.streamId = streamId;
        this.type = type;
        this.payload = payload;
    }

    boolean is(int expected) {
        return type == expected;
    }

    void release() {
        if (payload != null) payload.release();
    }

    static final class Decoder extends ByteToMessageDecoder {
        @Override
        protected void decode(ChannelHandlerContext context, ByteBuf input, List<Object> output) {
            if (input.readableBytes() < HEADER) return;
            int start = input.readerIndex();
            int streamId = input.readInt();
            int type = input.readUnsignedByte();
            int length = input.readInt();
            if (streamId < 0 || type < OPEN || type > DATAGRAM
                    || length < 0 || length > MAX_PAYLOAD) {
                input.readerIndex(start);
                throw new IllegalStateException("invalid TCP mux frame");
            }
            if (input.readableBytes() < length) {
                input.readerIndex(start);
                return;
            }
            ByteBuf payload;
            if (length > 0) {
                payload = input.readRetainedSlice(length);
            } else {
                // 空 UDP 数据报必须传一个可读长度为 0 的 ByteBuf，而不是 null。
                payload = type == DATAGRAM ? Unpooled.EMPTY_BUFFER : null;
            }
            output.add(new TcpFrame(streamId, type, payload));
        }
    }
}
