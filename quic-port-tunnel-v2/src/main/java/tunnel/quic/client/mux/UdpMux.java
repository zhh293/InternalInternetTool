package tunnel.quic.client.mux;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.channel.socket.DatagramPacket;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.transport.quic.DatagramSender;
import tunnel.quic.transport.quic.UdpSocket;

import java.io.IOException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/** UDP 关联在客户端的映射：本地 UDP 通道 ⇄ QUIC DATAGRAM。R06 */
public final class UdpMux extends Mux {
    private Timeout idleTimer;
    private long activity;

    UdpMux(MuxPool pool, Settings.Mapping mapping, QuicStreamChannel stream,
           Codec.Decoder decoder, ChannelHandler handshake) {
        super(pool, mapping, stream, decoder, handshake);
    }

    @Override
    public void start() {
        try {
            session.runtime().submit(() -> {
                Bootstrap bootstrap = new Bootstrap()
                        .group(session.runtime().group)
                        .channelFactory(UdpSocket::open)
                        .option(ChannelOption.AUTO_READ, false)
                        .handler(new SimpleChannelInboundHandler<DatagramPacket>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext context, DatagramPacket packet) {
                                if (mapping.local.equals(packet.sender())) {
                                    sendDatagram(packet.content().retain());
                                }
                            }

                            @Override
                            public void channelInactive(ChannelHandlerContext context) {
                                finish("udp_socket_closed", true);
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
                                session.metrics().count("udp.socket_error");
                            }
                        });
                session.runtime().execute(() -> bind(bootstrap));
            });
        } catch (RejectedExecutionException error) {
            reject(ErrorCode.CAPACITY);
        }
    }

    private void bind(Bootstrap bootstrap) {
        if (closed || pool.get(streamId) != this) return;
        ChannelFuture bind = bootstrap.bind(0);
        local = bind.channel();
        bind.addListener(done -> {
            if (closed || pool.get(streamId) != this) {
                bind.channel().close();
            } else if (done.isSuccess()) {
                activate(bind.channel());
            } else {
                reject(ErrorCode.CONNECT_FAILED);
            }
        });
    }

    private void activate(Channel channel) {
        if (closed || pool.get(streamId) != this) {
            channel.close();
            return;
        }
        local = channel;
        stream.pipeline().addLast(new SimpleChannelInboundHandler<ByteBuf>() {
            @Override
            protected void channelRead0(ChannelHandlerContext context, ByteBuf bytes) {
                finish("udp_stream_payload", true);
            }

            @Override
            public void channelInactive(ChannelHandlerContext context) {
                finish("association_closed", false);
            }

            @Override
            public void userEventTriggered(ChannelHandlerContext context, Object event) {
                if (event == ChannelInputShutdownEvent.INSTANCE) finish("association_fin", false);
                else context.fireUserEventTriggered(event);
            }

            @Override
            public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
                finish("association_error", true);
            }
        });
        removeHandshake();
        openSucceeded();
        channel.config().setAutoRead(true);
        touch();
        expireLater(session.limits().udpIdleMillis);
    }

    private void sendDatagram(ByteBuf payload) {
        try {
            if (closed || !ready) {
                session.metrics().count("udp.drop.opening");
                return;
            }
            int bytes = payload.readableBytes() + 8;
            if (!pool.reserveDatagram(this, bytes)) return;
            try {
                DatagramSender.Result result = DatagramSender.send(
                        session.connection(), streamId, payload, session.datagramLimit());
                switch (result) {
                    case ACCEPTED:
                        touch();
                        break;
                    case FULL:
                        session.metrics().count("udp.drop.native_full");
                        break;
                    case OVERSIZE:
                        session.metrics().count("udp.drop.oversize");
                        break;
                    case CLOSED:
                        session.metrics().count("udp.drop.transport");
                        finish("udp_transport_closed", true);
                        break;
                    default:
                        session.metrics().count("udp.drop.transport");
                }
            } finally {
                pool.releaseDatagram(this, bytes);
            }
        } finally {
            payload.release();
        }
    }

    @Override
    public void receiveDatagram(ByteBuf payload) {
        try {
            if (closed || local == null || !ready) {
                session.metrics().count("udp.drop.opening");
                return;
            }
            int bytes = payload.readableBytes() + 8;
            if (!pool.reserveDatagram(this, bytes)) return;
            try {
                if (UdpSocket.send(local, payload, mapping.local)) touch();
                else session.metrics().count("udp.drop.socket");
            } catch (IOException error) {
                session.metrics().count("udp.drop.socket");
            } finally {
                pool.releaseDatagram(this, bytes);
            }
        } finally {
            payload.release();
        }
    }

    private void touch() {
        activity = System.nanoTime();
    }

    private void expireLater(long delay) {
        if (closed) return;
        idleTimer = session.runtime().after(delay, () -> {
            if (closed) return;
            long idle = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - activity);
            if (idle >= session.limits().udpIdleMillis) finish("udp_idle", false);
            else expireLater(session.limits().udpIdleMillis - idle);
        });
    }

    @Override
    public void finish(String reason, boolean reset) {
        if (closed()) return;
        session.runtime().cancel(idleTimer);
        idleTimer = null;
        super.finish(reason, reset);
    }
}
