package tunnel.quic.core;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.handler.codec.quic.*;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.Wire;
import tunnel.quic.transport.quic.Transport;
import java.util.*;
import java.util.concurrent.TimeUnit;

public abstract class Session extends ChannelInboundHandlerAdapter {
    public final Transport transport;
    public final Settings.Limits limits;
    public final Metrics metrics;
    public final Map<Long, Flow> flows = new HashMap<>();
    public QuicChannel connection;
    public Channel control;
    public String id;
    public boolean closed, draining;
    public int datagramLimit;
    private int tcp, udp, opening;
    private int udpPackets, udpBytes;
    private int tcpBytes;
    private final Set<Runnable> tcpWaiters = new LinkedHashSet<>();
    private boolean wakeScheduled;
    private long lastActivity, pendingPing, pingSequence;
    private Timeout heartbeat, deadline;
    public static final int TCP_BUDGET = 16 * 1024 * 1024;
    public static final int UDP_PACKETS = 128;
    public static final int UDP_BYTES = 128 * 1360;

    protected Session(Transport transport, Settings.Limits limits, Metrics metrics) {
        this.transport = transport;
        this.limits = limits;
        this.metrics = metrics;
    }

    public void attach(QuicChannel peer) {
        if (connection != null) return;
        connection = peer;
        lastActivity = System.nanoTime();
        metrics.add("sessions", 1);
        deadline = transport.after(limits.loginMillis, () -> close("login_timeout"));
    }

    public void authenticated() {
        deadline.cancel();
        deadline = transport.after(limits.loginMillis, () -> close("register_timeout"));
        lastActivity = System.nanoTime();
        scheduleHeartbeat();
    }

    public void registered() {
        deadline.cancel();
        deadline = null;
    }

    public void controlHandler(Channel channel) {
        control = channel;
        channel.pipeline().addLast(new Wire.Decoder(false), new SimpleChannelInboundHandler<Wire.Frame>() {
            @Override protected void channelRead0(ChannelHandlerContext ctx, Wire.Frame frame) {
                if (closed) return;
                if (id != null && frame.type == Wire.Type.PING) {
                    lastActivity = System.nanoTime();
                    send(Wire.Type.PONG, frame.body);
                } else if (id != null && frame.type == Wire.Type.PONG) {
                    if (pendingPing != 0 && frame.number("seq") == pendingPing) {
                        pendingPing = 0;
                        lastActivity = System.nanoTime();
                    }
                } else {
                    controlFrame(frame);
                    lastActivity = System.nanoTime();
                }
            }

            @Override public void channelInactive(ChannelHandlerContext ctx) { close("control_closed"); }
            @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                close("control_protocol");
            }
        });
    }

    protected abstract void controlFrame(Wire.Frame frame);
    protected abstract void onClose(String reason);

    public void send(Wire.Type type, ObjectNode body) {
        Wire.send(control, type, body).addListener(f -> {
            if (!f.isSuccess()) close("control_write");
        });
    }

    public void error(long seq, Wire.Error code, String mapping) {
        metrics.count("error." + code);
        ObjectNode body = Wire.object().put("seq", seq).put("code", code.name());
        if (mapping != null) body.put("mappingId", mapping);
        send(Wire.Type.ERROR, body);
    }

    private void scheduleHeartbeat() {
        heartbeat = transport.after(limits.heartbeatMillis, () -> {
            if (closed) return;
            long idle = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastActivity);
            if (idle >= limits.deadMillis) {
                close("heartbeat_timeout");
                return;
            }
            if (idle >= limits.heartbeatMillis && pendingPing == 0) {
                pendingPing = ++pingSequence;
                send(Wire.Type.PING, Wire.object().put("seq", pendingPing));
            }
            scheduleHeartbeat();
        });
    }

    @Override public void channelActive(ChannelHandlerContext ctx) {
        attach((QuicChannel) ctx.channel());
        ctx.fireChannelActive();
    }

    @Override public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
        if (event instanceof QuicDatagramExtensionEvent) {
            datagramLimit = ((QuicDatagramExtensionEvent) event).maxLength();
        }
        ctx.fireUserEventTriggered(event);
    }

    @Override public void channelRead(ChannelHandlerContext ctx, Object message) {
        if (!(message instanceof ByteBuf)) {
            ctx.fireChannelRead(message);
            return;
        }
        try {
            ByteBuf buf = (ByteBuf) message;
            if (buf.readableBytes() < Wire.DATAGRAM_HEADER || closed) {
                metrics.count("udp.drop.header");
                return;
            }
            long streamId = buf.readLong();
            Flow flow = flows.get(streamId);
            if (flow == null || !flow.udp) {
                metrics.count("udp.drop.unknown");
                return;
            }
            flow.receiveDatagram(buf.retainedSlice());
        } finally {
            ReferenceCountUtil.release(message);
        }
    }

    @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) { close("quic_error"); }
    @Override public void channelInactive(ChannelHandlerContext ctx) { close("quic_closed"); }

    public boolean admit(Flow flow) {
        if (closed || draining || opening >= limits.opening || (flow.udp ? udp >= limits.udp : tcp >= limits.tcp)) {
            metrics.count("flow.reject.capacity");
            return false;
        }
        ++opening;
        if (flow.udp) ++udp; else ++tcp;
        flow.admitted = true;
        metrics.add("opening", 1);
        return true;
    }

    void activated(Flow flow) {
        --opening;
        metrics.add("opening", -1);
        metrics.add(flow.udp ? "active.udp" : "active.tcp", 1);
    }

    void remove(Flow flow) {
        if (flow.stream != null) flows.remove(flow.stream.streamId(), flow);
        if (!flow.admitted) return;
        if (flow.udp) --udp; else --tcp;
        if (flow.ready) metrics.add(flow.udp ? "active.udp" : "active.tcp", -1);
        else {
            --opening;
            metrics.add("opening", -1);
        }
        if (draining && tcp == 0) close("stopped");
    }

    public void drain() {
        if (closed || draining) return;
        draining = true;
        for (Flow flow : List.copyOf(flows.values())) {
            if (flow.udp || !flow.ready) flow.finish("draining", true);
        }
        if (closed) return;
        if (tcp == 0) close("stopped");
        else transport.after(limits.drainMillis, () -> close("drain_timeout"));
    }

    public void close(String reason) {
        if (closed) return;
        closed = true;
        metrics.count("session.close." + reason);
        if (connection != null) metrics.add("sessions", -1);
        if (heartbeat != null) heartbeat.cancel();
        if (deadline != null) deadline.cancel();
        onClose(reason);
        for (Flow flow : List.copyOf(flows.values())) flow.finish(reason, false);
        if (connection != null) connection.close();
    }

    boolean reserveTcp(String direction, int bytes) {
        if (tcpBytes + bytes > TCP_BUDGET) return false;
        tcpBytes += bytes;
        metrics.add("tcp.bytes." + direction, bytes);
        metrics.max("tcp.peak", tcpBytes);
        return true;
    }

    void releaseTcp(String direction, int bytes) {
        tcpBytes -= bytes;
        metrics.add("tcp.bytes." + direction, -bytes);
        if (bytes == 0 || tcpWaiters.isEmpty() || wakeScheduled || closed) return;
        wakeScheduled = true;
        transport.loop.execute(() -> {
            wakeScheduled = false;
            List<Runnable> waiting = List.copyOf(tcpWaiters);
            tcpWaiters.clear();
            waiting.forEach(Runnable::run);
        });
    }

    void waitForTcp(Runnable waiter) { tcpWaiters.add(waiter); }
    void cancelTcpWait(Runnable waiter) { tcpWaiters.remove(waiter); }

    boolean reserveDatagram(Flow flow, int bytes) {
        if (flow.udpPackets >= 8 || flow.udpBytes + bytes > 8 * 1360) {
            metrics.count("udp.drop.association_limit");
            return false;
        }
        if (udpPackets >= UDP_PACKETS || udpBytes + bytes > UDP_BYTES) {
            metrics.count("udp.drop.session_limit");
            return false;
        }
        ++udpPackets;
        ++flow.udpPackets;
        udpBytes += bytes;
        flow.udpBytes += bytes;
        metrics.add("udp.packets", 1);
        metrics.add("udp.bytes", bytes);
        metrics.max("udp.peak.bytes", udpBytes);
        return true;
    }

    void releaseDatagram(Flow flow, int bytes) {
        --udpPackets;
        --flow.udpPackets;
        udpBytes -= bytes;
        flow.udpBytes -= bytes;
        metrics.add("udp.packets", -1);
        metrics.add("udp.bytes", -bytes);
    }
}

