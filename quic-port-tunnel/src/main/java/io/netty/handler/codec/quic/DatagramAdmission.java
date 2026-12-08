package io.netty.handler.codec.quic;

import io.netty.buffer.ByteBuf;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * Adapter for the pinned Netty QUIC build. The stock write promise can report
 * success when its full-queue branch discards the current DATAGRAM.
 */
public final class DatagramAdmission {
    public enum Result { ACCEPTED, FULL, OVERSIZE, CLOSED, FAILED }

    private static final VarHandle CONNECTION;

    static {
        try {
            CONNECTION = MethodHandles.privateLookupIn(QuicheQuicChannel.class, MethodHandles.lookup())
                    .findVarHandle(QuicheQuicChannel.class, "connection", QuicheQuicConnection.class);
        } catch (ReflectiveOperationException error) {
            throw new ExceptionInInitializerError(error);
        }
    }

    private DatagramAdmission() {}

    public static Result send(QuicChannel channel, ByteBuf packet) {
        Result result = offer(channel, packet);
        if (result == Result.ACCEPTED || result == Result.FULL) flush(channel);
        return result;
    }

    public static Result offer(QuicChannel channel, ByteBuf packet) {
        if (!channel.eventLoop().inEventLoop() || !packet.isDirect() || packet.nioBufferCount() != 1) {
            throw new IllegalArgumentException("DATAGRAM requires its connection event loop and a direct buffer");
        }
        QuicheQuicConnection connection = (QuicheQuicConnection) CONNECTION.getVolatile(channel);
        if (!channel.isActive() || connection == null || connection.isFreed()) return Result.CLOSED;
        long nativeAddress = connection.address();
        int maximum = Quiche.quiche_conn_dgram_max_writable_len(nativeAddress);
        if (maximum <= 0) return Result.FAILED;
        int size = packet.readableBytes();
        if (size > maximum) return Result.OVERSIZE;
        int offered = Quiche.quiche_conn_dgram_send(nativeAddress, Quiche.readerMemoryAddress(packet), size);
        if (offered == size) return Result.ACCEPTED;
        if (offered == Quiche.QUICHE_ERR_DONE) return Result.FULL;
        if (offered == Quiche.QUICHE_ERR_BUFFER_TOO_SHORT) return Result.OVERSIZE;
        return Result.FAILED;
    }

    public static void flush(QuicChannel channel) {
        ((QuicheQuicChannel) channel).connectionSendAndFlush();
    }
}

