package tunnel.quic.client.session;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.quic.QuicDatagramExtensionEvent;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.client.mux.Mux;
import tunnel.quic.client.mux.MuxPool;
import tunnel.quic.client.mux.UdpMux;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.protocol.Open;
import tunnel.quic.protocol.OpenResult;
import tunnel.quic.transport.quic.QuicChannelAdapter;

/**
 * 客户端已认证会话的入口：父通道上处理 DATAGRAM，子流上只接受合法 OPEN。R04/R06
 */
public final class DispatchHandler extends ChannelInboundHandlerAdapter {
    private final ClientSession session;
    private final long generation;
    private final MuxPool pool;

    public DispatchHandler(ClientSession session, long generation, MuxPool pool) {
        this.session = session;
        this.generation = generation;
        this.pool = pool;
    }

    @Override
    public void channelRead(ChannelHandlerContext context, Object message) {
        if (!(message instanceof ByteBuf)) {
            context.fireChannelRead(message);
            return;
        }
        ByteBuf packet = (ByteBuf) message;
        try {
            if (packet.readableBytes() < 8 || !session.isCurrent(generation)) {
                session.metrics().count("udp.drop.header");
                return;
            }
            long streamId = packet.readLong();
            UdpMux mux = pool.udp(streamId);
            if (mux == null) {
                session.metrics().count("udp.drop.unknown");
                return;
            }
            mux.receiveDatagram(packet.retainedSlice());
        } finally {
            ReferenceCountUtil.release(message);
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext context, Object event) {
        if (event instanceof QuicDatagramExtensionEvent) {
            session.datagramLimit(((QuicDatagramExtensionEvent) event).maxLength());
        }
        context.fireUserEventTriggered(event);
    }

    @Override
    public void channelInactive(ChannelHandlerContext context) {
        session.closeGeneration(generation, "quic_closed");
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
        session.closeGeneration(generation, "quic_error");
    }

    void onStream(QuicStreamChannel stream) {
        if (!session.acceptsStreams() || !session.isCurrent(generation)
                || !QuicChannelAdapter.isBidirectional(stream)) {
            rejectStream(stream);
            return;
        }
        QuicChannelAdapter.stream(stream, session.limits(), true);
        Codec.Decoder decoder = new Codec.Decoder(Codec.Scope.HANDSHAKE);
        stream.pipeline().addLast(decoder, new OpeningHandler(stream, decoder));
    }

    private final class OpeningHandler extends SimpleChannelInboundHandler<Object> {
        private final QuicStreamChannel stream;
        private final Codec.Decoder decoder;
        private final Timeout firstFrame;
        private Mux mux;

        OpeningHandler(QuicStreamChannel stream, Codec.Decoder decoder) {
            this.stream = stream;
            this.decoder = decoder;
            this.firstFrame = session.runtime().after(session.limits().openMillis, () -> {
                if (mux == null && stream.isOpen()) rejectStream(stream);
            });
        }

        @Override
        protected void channelRead0(ChannelHandlerContext context, Object message) {
            firstFrame.cancel();
            if (!(message instanceof Open)) {
                fail(ErrorCode.BAD_STATE);
                return;
            }
            Open open = (Open) message;
            if (open.streamId != stream.streamId()) {
                fail(ErrorCode.BAD_STATE);
                return;
            }
            Settings.Mapping mapping = session.mapping(open.mappingId);
            if (mapping == null || !mapping.protocol().equals(open.protocol)) {
                fail(ErrorCode.UNKNOWN_MAPPING);
                return;
            }
            if (mapping.udp() && session.datagramLimit() == 0) {
                fail(ErrorCode.UNSUPPORTED);
                return;
            }
            mux = pool.admit(open, mapping, stream, decoder, this);
            if (mux == null) fail(ErrorCode.CAPACITY);
        }

        private void fail(ErrorCode error) {
            session.metrics().count("open.error." + error);
            Codec.sendOpenResult(stream, OpenResult.error(error)).addListener(written -> {
                if (!written.isSuccess()) {
                    stream.shutdown(1).addListener(ignored -> stream.close());
                } else {
                    stream.shutdownOutput().addListener(done -> stream.close());
                }
            });
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            firstFrame.cancel();
            if (mux != null) mux.finish("opening_closed", false);
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext context, Object event) {
            if (event == io.netty.channel.socket.ChannelInputShutdownEvent.INSTANCE) {
                firstFrame.cancel();
                if (mux != null) mux.finish("opening_fin", true);
                else rejectStream(stream);
            } else {
                context.fireUserEventTriggered(event);
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            firstFrame.cancel();
            if (mux != null) mux.finish("open_protocol", true);
            else rejectStream(stream);
        }
    }

    private static void rejectStream(QuicStreamChannel stream) {
        stream.shutdown(1).addListener(ignored -> stream.close());
    }
}
