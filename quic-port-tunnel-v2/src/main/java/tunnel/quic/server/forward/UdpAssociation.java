package tunnel.quic.server.forward;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamType;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.Open;
import tunnel.quic.protocol.OpenResult;
import tunnel.quic.server.binding.PortBinding;
import tunnel.quic.server.session.ServerSession;
import tunnel.quic.transport.quic.DatagramSender;
import tunnel.quic.transport.quic.QuicChannelAdapter;
import tunnel.quic.transport.quic.UdpSocket;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

/** 一个访客地址的 UDP 关联：双向流维持生命周期，载荷走 DATAGRAM。R06 */
public final class UdpAssociation implements ServerFlow {
    private final ServerSession session;
    private final PortBinding binding;
    private final InetSocketAddress visitor;
    private final Settings.Limits limits;
    private volatile QuicStreamChannel stream;
    private volatile long streamId = -1;
    private volatile boolean ready;
    private volatile boolean closed;
    private Codec.Decoder decoder;
    private ChannelHandler handshake;
    private volatile ByteBuf first;
    private volatile int firstCharge;
    private volatile Timeout openTimer;
    private volatile Timeout idleTimer;
    private volatile long activity;
    public int udpPackets;
    public int udpBytes;

    public UdpAssociation(ServerSession session, PortBinding binding, InetSocketAddress visitor) {
        this.session = session;
        this.binding = binding;
        this.visitor = visitor;
        this.limits = session.limits();
    }

    public synchronized void start(ByteBuf firstPacket) {
        if (!binding.published() || session.closed() || session.draining()) {
            firstPacket.release();
            return;
        }
        if (!session.admit(this)) {
            session.metrics().count("udp.drop.capacity");
            firstPacket.release();
            return;
        }
        if (!saveFirst(firstPacket)) {
            finish("oversize_first", true);
            return;
        }
        openTimer = session.runtime().after(ownerLoop(), limits.openMillis, () -> finish("open_timeout", true));
        session.connection().createStream(QuicStreamType.BIDIRECTIONAL,
                new io.netty.channel.ChannelInitializer<QuicStreamChannel>() {
                    @Override
                    protected void initChannel(QuicStreamChannel stream) {
                        QuicChannelAdapter.stream(stream, limits, true);
                        UdpAssociation.this.stream = stream;
                        streamId = stream.streamId();
                        session.attach(UdpAssociation.this, streamId);
                        decoder = new Codec.Decoder(Codec.Scope.HANDSHAKE);
                        handshake = new Handshake();
                        stream.pipeline().addLast(decoder, handshake);
                    }
                }).addListener(done -> {
                    if (!done.isSuccess()) {
                        finish("stream_limit", true);
                    } else if (!closed) {
                        Codec.sendOpen(stream, new Open(stream.streamId(), binding.spec().id, binding.spec().protocol));
                    }
                });
    }

    private boolean saveFirst(ByteBuf packet) {
        int bytes = packet.readableBytes() + 8;
        if (!permitted(bytes)) {
            session.metrics().count("udp.drop.oversize");
            packet.release();
            return false;
        }
        if (!session.reserveDatagram(this, bytes)) {
            packet.release();
            return false;
        }
        first = packet;
        firstCharge = bytes;
        return true;
    }

    public synchronized void offer(ByteBuf packet) {
        if (closed) {
            packet.release();
            return;
        }
        if (!ready) {
            session.metrics().count("udp.drop.opening");
            packet.release();
            return;
        }
        send(packet);
    }

    private synchronized void send(ByteBuf packet) {
        try {
            int bytes = packet.readableBytes() + 8;
            if (!permitted(bytes)) {
                session.metrics().count("udp.drop.oversize");
                return;
            }
            if (!session.reserveDatagram(this, bytes)) return;
            try {
                DatagramSender.Result result = session.sendDatagram(streamId, packet);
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
                session.releaseDatagram(this, bytes);
            }
        } finally {
            packet.release();
        }
    }

    private boolean permitted(int bytes) {
        return session.datagramLimit() > 0 && bytes <= session.datagramLimit();
    }

    private synchronized void accept() {
        if (closed) return;
        session.runtime().cancel(openTimer);
        openTimer = null;
        ready = true;
        session.activated(this);
        session.metrics().count("flow.ready.udp");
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
        touch();
        solveFirst();
        expireLater(limits.udpIdleMillis);
        trace("ready");
    }

    private synchronized void solveFirst() {
        if (first == null) return;
        ByteBuf packet = first;
        first = null;
        try {
            DatagramSender.Result result = session.sendDatagram(streamId, packet);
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
                default:
                    session.metrics().count("udp.drop.transport");
            }
        } finally {
            packet.release();
            session.releaseDatagram(this, firstCharge);
        }
    }

    public synchronized void receiveDatagram(ByteBuf payload) {
        try {
            if (closed || !ready) {
                session.metrics().count("udp.drop.opening");
                return;
            }
            int bytes = payload.readableBytes() + 8;
            if (!session.reserveDatagram(this, bytes)) return;
            try {
                Channel listener = binding.listener();
                if (listener != null && !listener.eventLoop().inEventLoop()) {
                    ByteBuf copy = payload.retainedDuplicate();
                    listener.eventLoop().execute(() -> {
                        try {
                            if (!closed && UdpSocket.send(listener, copy, visitor)) touch();
                            else session.metrics().count("udp.drop.socket");
                        } catch (IOException error) {
                            session.metrics().count("udp.drop.socket");
                        } finally {
                            copy.release();
                        }
                    });
                } else if (listener != null && UdpSocket.send(listener, payload, visitor)) {
                    touch();
                } else {
                    session.metrics().count("udp.drop.socket");
                }
            } catch (IOException error) {
                session.metrics().count("udp.drop.socket");
            } finally {
                session.releaseDatagram(this, bytes);
            }
        } finally {
            payload.release();
        }
    }

    private final class Handshake extends SimpleChannelInboundHandler<Object> {
        @Override
        protected void channelRead0(ChannelHandlerContext context, Object message) {
            if (!(message instanceof OpenResult)) {
                finish("open_protocol", true);
                return;
            }
            OpenResult result = (OpenResult) message;
            if (result.ok) {
                accept();
            } else {
                session.metrics().count("peer.open.error." + result.error);
                finish("peer_open_error", false);
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            finish("opening_closed", false);
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext context, Object event) {
            if (event == ChannelInputShutdownEvent.INSTANCE) finish("opening_fin", true);
            else context.fireUserEventTriggered(event);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            finish("open_protocol", true);
        }
    }

    private void removeHandshake() {
        if (handshake != null && stream.pipeline().context(handshake) != null) stream.pipeline().remove(handshake);
        if (decoder != null && stream.pipeline().context(decoder) != null) stream.pipeline().remove(decoder);
        decoder = null;
        handshake = null;
    }

    private io.netty.channel.EventLoop ownerLoop() {
        Channel listener = binding.listener();
        return listener == null ? session.connection().eventLoop() : listener.eventLoop();
    }

    private void touch() {
        activity = System.nanoTime();
    }

    private void expireLater(long delay) {
        if (closed) return;
        idleTimer = session.runtime().after(ownerLoop(), delay, () -> {
            if (closed) return;
            long idle = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - activity);
            if (idle >= limits.udpIdleMillis) finish("udp_idle", false);
            else expireLater(limits.udpIdleMillis - idle);
        });
    }

    private void trace(String action) {
        if (Boolean.getBoolean("tunnel.trace.flows")) {
            System.out.println("session=" + session.id() + " stream=" + streamId
                    + " mapping=" + binding.spec().id + " visitor=" + visitor + " event=" + action);
        }
    }

    @Override
    public synchronized void finish(String reason, boolean reset) {
        if (closed) return;
        closed = true;
        session.runtime().cancel(openTimer);
        session.runtime().cancel(idleTimer);
        if (first != null) {
            first.release();
            first = null;
            session.releaseDatagram(this, firstCharge);
        }
        session.remove(this);
        binding.remove(this);
        session.metrics().count("flow.close." + reason);
        trace(reason);
        if (stream != null && stream.isOpen()) {
            if (reset) stream.shutdown(1).addListener(ignored -> stream.close());
            else stream.close();
        }
    }

    public InetSocketAddress visitor() {
        return visitor;
    }

    @Override
    public boolean udp() {
        return true;
    }

    @Override
    public boolean ready() {
        return ready;
    }

    @Override
    public long streamId() {
        return streamId;
    }
}
