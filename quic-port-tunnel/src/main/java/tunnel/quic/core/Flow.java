package tunnel.quic.core;

import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import java.io.IOException;
import tunnel.quic.transport.quic.UdpSocket;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.handler.codec.quic.*;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings.Mapping;
import tunnel.quic.protocol.Wire;
import tunnel.quic.transport.quic.Transport;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public final class Flow {
    public final Session session;
    public final Mapping mapping;
    public final boolean udp, serverSide;
    public QuicStreamChannel stream;
    public Channel local;
    public InetSocketAddress visitor;
    public boolean admitted, ready, closed;
    private boolean rejecting;
    int udpBytes, udpPackets;
    private long activity;
    private Timeout openTimer, idleTimer, finTimer;
    private ByteBuf first;
    private int firstCharge;
    private Runnable ending = () -> {};
    private Wire.Decoder decoder;
    private ChannelHandlerAdapter handshake;

    public Flow(Session session, Mapping mapping, boolean serverSide) {
        this.session = session;
        this.mapping = mapping;
        this.udp = mapping.udp();
        this.serverSide = serverSide;
    }

    public void start(Runnable onEnding) {
        ending = onEnding;
        openTimer = session.transport.after(session.limits.openMillis, () -> {
            if (!serverSide && stream != null) reject(Wire.Error.CONNECT_TIMEOUT);
            else finish("open_timeout", true);
        });
    }

    public void attach(QuicStreamChannel channel) {
        if (closed || session.closed || channel.type() != QuicStreamType.BIDIRECTIONAL) {
            channel.close();
            return;
        }
        stream = channel;
        if (session.flows.putIfAbsent(stream.streamId(), this) != null) {
            throw new IllegalStateException("duplicate native stream");
        }
    }

    public void readHandshake(Consumer<Wire.Frame> onFrame) {
        decoder = new Wire.Decoder(true);
        handshake = new SimpleChannelInboundHandler<Wire.Frame>() {
            @Override protected void channelRead0(ChannelHandlerContext ctx, Wire.Frame frame) { onFrame.accept(frame); }
            @Override public void channelInactive(ChannelHandlerContext ctx) {
                finish("opening_closed", false);
                ctx.fireChannelInactive();
            }
            @Override public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
                if (event == ChannelInputShutdownEvent.INSTANCE) finish("opening_fin", true);
                else ctx.fireUserEventTriggered(event);
            }
            @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                finish("open_protocol", true);
            }
        };
        stream.pipeline().addLast(decoder, handshake);
    }

    public void adoptedHandshake(Wire.Decoder oldDecoder, ChannelHandlerAdapter oldHandler) {
        decoder = oldDecoder;
        handshake = oldHandler;
    }

    public void sendOpen() {
        Wire.send(stream, Wire.Type.OPEN, Wire.object().put("streamId", Long.toString(stream.streamId()))
                .put("id", mapping.id).put("protocol", mapping.protocol)).addListener(f -> {
                    if (!f.isSuccess()) finish("open_write", true);
                });
    }

    public void accept() {
        if (closed || rejecting) return;
        if (!serverSide) {
            Wire.send(stream, Wire.Type.OPEN_OK, Wire.object()).addListener(f -> {
                if (!f.isSuccess()) finish("open_ack_write", true);
            });
        }
        if (closed) return;
        openTimer.cancel();
        ready = true;
        session.activated(this);
        session.metrics.count("flow.ready." + mapping.protocol);
        trace("ready");
        if (udp) {
            stream.pipeline().addLast(new SimpleChannelInboundHandler<ByteBuf>() {
                @Override protected void channelRead0(ChannelHandlerContext ctx, ByteBuf data) {
                    finish("udp_stream_payload", true);
                }

                @Override public void channelInactive(ChannelHandlerContext ctx) { finish("association_closed", false); }

                @Override public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
                    if (event == ChannelInputShutdownEvent.INSTANCE) finish("association_fin", false);
                    else ctx.fireUserEventTriggered(event);
                }

                @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                    finish("association_error", true);
                }
            });
            replaceHandshake();
            if (!serverSide) local.config().setAutoRead(true);
            touch();
            expireLater(session.limits.udpIdleMillis);
            if (first != null) {
                ByteBuf packet = first;
                first = null;
                session.releaseDatagram(this, firstCharge);
                sendDatagram(packet);
            }
        } else {
            stream.config().setAutoRead(false);
            TcpPipe pipe = new TcpPipe(this);
            pipe.install();
            replaceHandshake();
            pipe.start();
        }
    }

    private void replaceHandshake() {
        stream.pipeline().remove(handshake);
        stream.pipeline().remove(decoder);
        decoder = null;
        handshake = null;
    }

    public void reject(Wire.Error error) {
        if (closed || rejecting) return;
        rejecting = true;
        if (openTimer != null) openTimer.cancel();
        session.metrics.count("open.error." + error);
        Wire.send(stream, Wire.Type.OPEN_ERR, Wire.object().put("code", error.name())).addListener(f -> {
            if (!f.isSuccess()) finish(error.name(), true);
            else stream.shutdownOutput().addListener(done -> finish(error.name(), !done.isSuccess()));
        });
    }

    public void saveFirst(ByteBuf payload) {
        int bytes = payload.readableBytes() + Wire.DATAGRAM_HEADER;
        if (!permittedSize(bytes) || !session.reserveDatagram(this, bytes)) {
            payload.release();
            return;
        }
        first = payload;
        firstCharge = bytes;
    }

    public void sendDatagram(ByteBuf payload) {
        if (closed || !ready) {
            session.metrics.count("udp.drop.opening");
            payload.release();
            return;
        }
        int bytes = payload.readableBytes() + Wire.DATAGRAM_HEADER;
        if (!permittedSize(bytes) || !session.reserveDatagram(this, bytes)) {
            payload.release();
            return;
        }
        ByteBuf packet = session.connection.alloc().directBuffer(bytes, bytes);
        packet.writeLong(stream.streamId()).writeBytes(payload);
        payload.release();
        try {
            switch (DatagramAdmission.send(session.connection, packet)) {
                case ACCEPTED: touch(); break;
                case OVERSIZE: session.metrics.count("udp.drop.oversize"); break;
                case FULL: session.metrics.count("udp.drop.native_full"); break;
                default: session.metrics.count("udp.drop.transport");
            }
        } finally {
            packet.release();
            session.releaseDatagram(this, bytes);
        }
    }

    private boolean permittedSize(int bytes) {
        if (bytes <= session.datagramLimit && bytes <= 1350) return true;
        session.metrics.count("udp.drop.oversize");
        return false;
    }

    public void receiveDatagram(ByteBuf payload) {
        if (closed || local == null || (!ready && !serverSide)) {
            session.metrics.count("udp.drop.opening");
            payload.release();
            return;
        }
        int bytes = payload.readableBytes() + Wire.DATAGRAM_HEADER;
        if (!session.reserveDatagram(this, bytes)) {
            payload.release();
            return;
        }
        try {
            if (UdpSocket.send(local, payload, serverSide ? visitor : mapping.local)) touch();
            else session.metrics.count("udp.drop.socket");
        } catch (IOException error) {
            session.metrics.count("udp.drop.socket");
        } finally {
            payload.release();
            session.releaseDatagram(this, bytes);
        }
    }

    private void touch() { activity = System.nanoTime(); }

    private void expireLater(long delay) {
        idleTimer = session.transport.after(delay, () -> {
            if (closed) return;
            long idle = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - activity);
            if (idle >= session.limits.udpIdleMillis) finish("udp_idle", false);
            else expireLater(session.limits.udpIdleMillis - idle);
        });
    }

    void startFinDeadline() {
        if (finTimer == null) {
            finTimer = session.transport.after(session.limits.drainMillis, () -> finish("fin_timeout", true));
        }
    }

    private void trace(String action) {
        if (Boolean.getBoolean("tunnel.trace.flows") && stream != null) {
            System.out.println("session=" + session.id + " stream=" + stream.streamId()
                    + " mapping=" + mapping.id + " event=" + action);
        }
    }

    public void finish(String reason, boolean reset) {
        if (closed) return;
        closed = true;
        if (openTimer != null) openTimer.cancel();
        if (idleTimer != null) idleTimer.cancel();
        if (finTimer != null) finTimer.cancel();
        if (first != null) {
            first.release();
            first = null;
            session.releaseDatagram(this, firstCharge);
        }
        ending.run();
        session.remove(this);
        session.metrics.count("flow.close." + reason);
        trace(reason);
        if (stream != null && stream.isOpen()) {
            if (reset) stream.shutdown(1).addListener(f -> stream.close());
            else stream.close();
        }
        if (local != null && !(serverSide && udp)) local.close();
    }
}

