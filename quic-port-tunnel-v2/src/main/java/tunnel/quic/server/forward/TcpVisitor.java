package tunnel.quic.server.forward;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.channel.socket.DuplexChannel;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.Open;
import tunnel.quic.protocol.OpenResult;
import tunnel.quic.server.binding.PortBinding;
import tunnel.quic.server.session.ServerSession;
import tunnel.quic.transport.TunnelChannel;

import java.util.concurrent.TimeUnit;

/** 一个公网 TCP 访客：访客 TCP ⇄ 一条 QUIC 双向流。R04/R05 */
public final class TcpVisitor implements ServerFlow {
    private final ServerSession session;
    private final PortBinding binding;
    private final Channel visitor;
    private final Settings.Limits limits;
    private volatile TunnelChannel stream;
    private volatile long streamId = -1;
    private volatile boolean ready;
    private volatile boolean closed;
    private volatile Timeout openTimer;
    private volatile Timeout finTimer;
    private Codec.Decoder decoder;
    private ChannelHandler handshake;
    private volatile Leg upload;
    private volatile Leg download;

    public TcpVisitor(ServerSession session, PortBinding binding, Channel visitor) {
        this.session = session;
        this.binding = binding;
        this.visitor = visitor;
        this.limits = session.limits();
    }

    public synchronized void start() {
        if (!binding.published() || session.closed() || session.draining()) {
            visitor.close();
            return;
        }
        if (!session.admit(this)) {
            visitor.close();
            return;
        }
        binding.add(this);
        openTimer = session.runtime().after(limits.openMillis, () -> finish("open_timeout", true));
        visitor.closeFuture().addListener(done -> {
            if (!ready) finish("visitor_closed", true);
        });
        session.connection().openStream().whenComplete((stream, failure) ->
                session.execute(() -> opened(stream, failure)));
    }

    private synchronized void opened(TunnelChannel stream, Throwable failure) {
        if (closed) {
            if (stream != null) stream.close();
            return;
        }
        if (failure != null) {
            finish("stream_limit", true);
            return;
        }
        this.stream = stream;
        streamId = stream.streamId();
        session.attach(this, streamId);
        decoder = new Codec.Decoder(Codec.Scope.HANDSHAKE);
        handshake = new Handshake();
        stream.pipeline().addLast(decoder, handshake);
        Codec.sendOpen(stream, new Open(stream.streamId(), binding.spec().id, binding.spec().protocol))
                .addListener(done -> {
                    if (!done.isSuccess()) finish("open_write", true);
                });
    }

    private synchronized void accept() {
        if (closed) return;
        session.runtime().cancel(openTimer);
        openTimer = null;
        ready = true;
        session.activated(this);
        session.metrics().count("flow.ready." + binding.spec().protocol);
        stream.config().setAutoRead(false);
        upload = new Leg(visitor, stream, "upload1");
        download = new Leg(stream, visitor, "download2");
        upload.opposite = download;
        download.opposite = upload;
        visitor.pipeline().addLast(upload);
        stream.pipeline().addLast(download);
        removeHandshake();
        upload.start();
        download.start();
        trace("ready");
    }

    private void removeHandshake() {
        if (handshake != null && stream.pipeline().context(handshake) != null) stream.pipeline().remove(handshake);
        if (decoder != null && stream.pipeline().context(decoder) != null) stream.pipeline().remove(decoder);
        decoder = null;
        handshake = null;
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

    private final class Leg extends SimpleChannelInboundHandler<ByteBuf> {
        final Channel source;
        final Channel destination;
        final String direction;
        Leg opposite;
        boolean started;
        boolean reading;
        boolean inputFin;
        boolean outputFin;
        boolean shuttingDown;
        int reserved;
        int pending;
        long pausedAt;
        final Runnable wake = this::readNext;

        Leg(Channel source, Channel destination, String direction) {
            this.source = source;
            this.destination = destination;
            this.direction = direction;
        }

        void start() {
            started = true;
            readNext();
        }

        void readNext() {
            if (!source.eventLoop().inEventLoop()) {
                source.eventLoop().execute(this::readNext);
                return;
            }
            if (!started || closed || inputFin || reading) return;
            if (!destination.isActive()) {
                finish("destination_closed", true);
                return;
            }
            int batch = 4 * limits.tcpChunk;
            boolean writable = pending < batch && destination.isWritable();
            boolean reservedBatch = writable && session.reserveTcp(direction, batch);
            if (writable && !reservedBatch) session.waitForTcp(wake);
            else session.cancelTcpWait(wake);
            if (!reservedBatch) {
                if (pausedAt == 0) {
                    pausedAt = System.nanoTime();
                    session.metrics().count("tcp.pause." + direction);
                    session.metrics().add("tcp.paused." + direction, 1);
                }
                return;
            }
            clearPause();
            reserved = batch;
            reading = true;
            source.read();
        }

        @Override
        protected void channelRead0(ChannelHandlerContext context, ByteBuf bytes) {
            int size = bytes.readableBytes();
            if (size == 0 || closed) return;
            if (reading && size <= reserved) {
                reserved -= size;
            } else if (!started && size <= limits.tcpChunk && session.reserveTcp(direction, size)) {
                // OPEN 握手移除解码器时同一 cumulation 里的业务字节。
            } else {
                finish("read_batch_limit", true);
                return;
            }
            session.metrics().addTotal("total.bytes", size);
            session.metrics().addTotal("total.tcp.bytes", size);
            pending += size;
            destination.write(bytes.retain()).addListener(done -> {
                pending -= size;
                session.releaseTcp(direction, size);
                if (!done.isSuccess()) {
                    finish("tcp_write", true);
                } else {
                    propagateFin();
                    readNext();
                }
            });
        }

        @Override
        public void channelReadComplete(ChannelHandlerContext context) {
            destination.flush();
            returnUnused();
            readNext();
        }

        @Override
        public void channelWritabilityChanged(ChannelHandlerContext context) {
            if (opposite != null) opposite.readNext();
            context.fireChannelWritabilityChanged();
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext context, Object event) {
            if (event == ChannelInputShutdownEvent.INSTANCE) {
                inputFin = true;
                session.cancelTcpWait(wake);
                clearPause();
                returnUnused();
                startFinDeadline();
                propagateFin();
            } else {
                context.fireUserEventTriggered(event);
            }
        }

        void propagateFin() {
            if (closed || !inputFin || pending != 0 || shuttingDown) return;
            shuttingDown = true;
            shutdownOutput(destination).addListener(done -> {
                if (!done.isSuccess()) {
                    finish("fin_write", true);
                } else {
                    outputFin = true;
                    closeWhenDrained();
                }
            });
        }

        void closeWhenDrained() {
            if (outputFin && opposite.outputFin) finish("tcp_fin", false);
        }

        io.netty.channel.ChannelFuture shutdownOutput(Channel channel) {
            if (channel instanceof TunnelChannel) return ((TunnelChannel) channel).shutdownOutput();
            return ((DuplexChannel) channel).shutdownOutput();
        }

        void returnUnused() {
            if (!reading) return;
            reading = false;
            session.releaseTcp(direction, reserved);
            reserved = 0;
        }

        void clearPause() {
            if (pausedAt == 0) return;
            session.metrics().add("tcp.pause.nanos." + direction, System.nanoTime() - pausedAt);
            session.metrics().add("tcp.paused." + direction, -1);
            pausedAt = 0;
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            session.cancelTcpWait(wake);
            returnUnused();
            clearPause();
            if (shuttingDown && opposite.shuttingDown) closeWhenDrained();
            else finish("tcp_closed", true);
            context.fireChannelInactive();
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            finish("tcp_error", true);
        }
    }

    private void startFinDeadline() {
        if (finTimer == null) {
            finTimer = session.runtime().after(limits.drainMillis, () -> finish("fin_timeout", true));
        }
    }

    private void trace(String action) {
        if (Boolean.getBoolean("tunnel.trace.flows")) {
            System.out.println("session=" + session.id() + " stream=" + streamId
                    + " mapping=" + binding.spec().id + " event=" + action);
        }
    }

    @Override
    public synchronized void finish(String reason, boolean reset) {
        if (closed) return;
        closed = true;
        session.runtime().cancel(openTimer);
        session.runtime().cancel(finTimer);
        session.remove(this);
        binding.remove(this);
        session.metrics().count("flow.close." + reason);
        trace(reason);
        if (stream != null && stream.isOpen()) {
            if (reset) stream.shutdown(1).addListener(ignored -> stream.close());
            else stream.close();
        }
        visitor.close();
    }

    @Override
    public boolean udp() {
        return false;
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
