package tunnel.quic.server.session;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.core.Metrics;
import tunnel.quic.core.spi.Invoker;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.ControlMessage;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.protocol.MappingSpec;
import tunnel.quic.server.binding.BindingRegistry;
import tunnel.quic.server.forward.ServerFlow;
import tunnel.quic.server.forward.UdpAssociation;
import tunnel.quic.transport.TunnelChannel;
import tunnel.quic.transport.TunnelConnection;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * 每个 QUIC 连接一个服务端会话：登录、注册事务、心跳、访客流计数和 DATAGRAM 路由。R01/R03/R07
 */
public final class ServerSession {
    private final Runtime runtime;
    private final Settings.Server config;
    private final Settings.Limits limits;
    private final Metrics metrics;
    private final BindingRegistry bindings;
    private final SessionRegistry registry;
    private final Invoker invoker;
    private final TunnelConnection connection;
    private final Map<Long, ServerFlow> flows = new ConcurrentHashMap<>();
    private final Set<ServerFlow> allFlows = ConcurrentHashMap.newKeySet();
    private final Set<Runnable> tcpWaiters = ConcurrentHashMap.newKeySet();

    private TunnelChannel control;
    private String clientId;
    private String sessionId;
    private Settings.Permission permission;
    private boolean rejected;
    private boolean registeredOrPending;
    private volatile boolean ready;
    private volatile boolean closed;
    private volatile boolean draining;
    private int tcp;
    private int udp;
    private int opening;
    private int tcpBytes;
    private int udpPackets;
    private int udpBytes;
    private boolean wakeScheduled;
    private long lastActivity;
    private long pendingPing;
    private long pingSequence;
    private Timeout deadline;
    private Timeout heartbeat;
    private Timeout drainDeadline;

    public ServerSession(Runtime runtime, Settings.Server config, BindingRegistry bindings,
                         SessionRegistry registry, Invoker invoker, TunnelConnection connection) {
        this.runtime = runtime;
        this.config = config;
        this.limits = config.limits;
        this.metrics = runtime.metrics;
        this.bindings = bindings;
        this.registry = registry;
        this.invoker = invoker;
        this.connection = connection;
        lastActivity = System.nanoTime();
        metrics.add("sessions", 1);
        deadline = runtime.after(connection.eventLoop(), limits.loginMillis, () -> close("login_timeout"));
    }

    public void onStream(TunnelChannel stream) {
        if (closed || control != null || stream.streamId() != 0) {
            stream.shutdown(1).addListener(ignored -> stream.close());
            return;
        }
        control = stream;
        stream.pipeline().addLast(new Codec.Decoder(Codec.Scope.CONTROL),
                new SimpleChannelInboundHandler<ControlMessage>() {
                    @Override
                    protected void channelRead0(ChannelHandlerContext context, ControlMessage message) {
                        if (closed) return;
                        lastActivity = System.nanoTime();
                        if (message.type == ControlMessage.Type.PING) {
                            send(ControlMessage.pong(message.seq));
                            return;
                        }
                        if (message.type == ControlMessage.Type.PONG) {
                            if (pendingPing != 0 && message.seq == pendingPing) pendingPing = 0;
                            return;
                        }
                        onControl(message);
                    }

                    @Override
                    public void channelInactive(ChannelHandlerContext context) {
                        close("control_closed");
                    }

                    @Override
                    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
                        close("control_protocol");
                    }
                });
    }

    private void onControl(ControlMessage message) {
        if (rejected) return;
        if (sessionId == null) {
            if (message.type != ControlMessage.Type.LOGIN) {
                close("expected_login");
            } else {
                login(message);
            }
            return;
        }
        if (message.type != ControlMessage.Type.REGISTER || registeredOrPending || draining) {
            error(message.type == ControlMessage.Type.REGISTER ? message.seq : 0, ErrorCode.BAD_STATE, null);
            return;
        }
        registeredOrPending = true;
        register(message);
    }

    private void login(ControlMessage message) {
        Settings.Permission rule = config.permissions.get(message.clientId);
        if (rule == null || !MessageDigest.isEqual(
                rule.credential.getBytes(StandardCharsets.UTF_8),
                message.credential.getBytes(StandardCharsets.UTF_8))) {
            rejectLogin(ErrorCode.AUTH);
            return;
        }
        if (!registry.register(message.clientId, this)) {
            rejectLogin(ErrorCode.SESSION_BUSY);
            return;
        }
        clientId = message.clientId;
        permission = rule;
        sessionId = UUID.randomUUID().toString();
        authenticated();
        send(ControlMessage.loginOk(sessionId, datagramLimit() > 0));
        System.out.println("session=" + sessionId + " state=AUTHENTICATED client=" + clientId
                    + " thread=" + connection.eventLoop());
    }

    private void rejectLogin(ErrorCode code) {
        rejected = true;
        metrics.count("login.reject." + code);
        error(0, code, null);
    }

    private void authenticated() {
        runtime.cancel(deadline);
        deadline = runtime.after(limits.loginMillis, () -> close("register_timeout"));
        lastActivity = System.nanoTime();
        scheduleHeartbeat();
    }

    private void register(ControlMessage request) {
        long seq = request.seq;
        List<MappingSpec> mappings = request.mappings;
        Set<String> ids = new HashSet<>();
        Set<String> keys = new HashSet<>();
        if (mappings.isEmpty() || mappings.size() > limits.mappings) {
            error(seq, ErrorCode.INVALID_MAPPING, null);
            return;
        }
        for (MappingSpec mapping : mappings) {
            if (!ids.add(mapping.id) || !keys.add(mapping.protocol + ":" + mapping.remotePort)) {
                error(seq, ErrorCode.CONFLICT, mapping.id);
                return;
            }
            if (!permission.allows(mapping)) {
                error(seq, ErrorCode.FORBIDDEN, mapping.id);
                return;
            }
            if (mapping.udp() && datagramLimit() == 0) {
                error(seq, ErrorCode.UNSUPPORTED, mapping.id);
                return;
            }
        }
        try {
            runtime.submit(() -> invoker.invoke(
                    new Invoker.Context(Invoker.Operation.BIND, config.endpoint.toString(), clientId, sessionId),
                    () -> bindings.bind(this, mappings)
            ).whenComplete((ignored, failure) -> runtime.execute(() -> registered(seq, mappings, failure))));
        } catch (RejectedExecutionException error) {
            runtime.execute(() -> registered(seq, mappings, error));
        }
    }

    private void registered(long seq, List<MappingSpec> mappings, Throwable failure) {
        if (closed || draining) return;
        if (failure == null) {
            runtime.cancel(deadline);
            deadline = null;
            ready = true;
            send(ControlMessage.registerOk(seq, mappings));
            System.out.println("session=" + sessionId + " state=READY bindings=" + mappings.size());
            for (MappingSpec mapping : mappings) {
                System.out.println("session=" + sessionId + " mapping=" + mapping.id
                        + " protocol=" + mapping.protocol + " port=" + mapping.remotePort);
            }
        } else {
            bindings.remove(this, false);
            Throwable cause = failure instanceof CompletionException ? failure.getCause() : failure;
            if (cause instanceof BindingRegistry.Failure) {
                BindingRegistry.Failure bind = (BindingRegistry.Failure) cause;
                error(seq, bind.error, bind.mapping);
            } else {
                error(seq, ErrorCode.BIND_FAILED, null);
            }
        }
    }

    private void scheduleHeartbeat() {
        heartbeat = runtime.after(connection.eventLoop(), limits.heartbeatMillis, () -> {
            if (closed) return;
            long idle = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastActivity);
            if (idle >= limits.deadMillis) {
                close("heartbeat_timeout");
                return;
            }
            if (idle >= limits.heartbeatMillis && pendingPing == 0) {
                pendingPing = ++pingSequence;
                send(ControlMessage.ping(pendingPing));
            }
            scheduleHeartbeat();
        });
    }

    public void error(long seq, ErrorCode code, String mappingId) {
        metrics.count("error." + code);
        send(ControlMessage.error(seq, code, mappingId));
    }

    private void send(ControlMessage message) {
        if (control == null) return;
        Codec.send(control, message).addListener(done -> {
            if (!done.isSuccess()) close("control_write");
        });
    }

    public synchronized boolean admit(ServerFlow flow) {
        if (closed || draining || opening >= limits.opening
                || (flow.udp() ? udp >= limits.udp : tcp >= limits.tcp)) {
            metrics.count("flow.reject.capacity");
            return false;
        }
        ++opening;
        if (flow.udp()) ++udp;
        else ++tcp;
        allFlows.add(flow);
        metrics.add("opening", 1);
        return true;
    }

    public synchronized void activated(ServerFlow flow) {
        --opening;
        metrics.add("opening", -1);
        metrics.add(flow.udp() ? "active.udp" : "active.tcp", 1);
        if (sessionId != null) {
            metrics.count("served." + (flow.udp() ? "udp" : "tcp") + "." + sessionId.replace("-", ""));
        }
    }

    /** 端口组选会话时使用：未关闭、未排空且对应协议仍有名额。R09 */
    public synchronized boolean usable(boolean datagram) {
        if (closed || draining || !connection.isActive() || opening >= limits.opening) return false;
        return datagram ? udp < limits.udp : tcp < limits.tcp;
    }

    public synchronized void attach(ServerFlow flow, long streamId) {
        if (flows.putIfAbsent(streamId, flow) != null) throw new IllegalStateException("duplicate native stream");
    }

    public void remove(ServerFlow flow) {
        boolean stop;
        synchronized (this) {
            allFlows.remove(flow);
            if (flow.streamId() >= 0) flows.remove(flow.streamId(), flow);
            if (flow.udp()) --udp;
            else --tcp;
            if (flow.ready()) metrics.add(flow.udp() ? "active.udp" : "active.tcp", -1);
            else {
                --opening;
                metrics.add("opening", -1);
            }
            stop = draining && tcp == 0;
        }
        if (stop) close("stopped");
    }

    public synchronized boolean reserveTcp(String direction, int bytes) {
        if (tcpBytes + bytes > limits.tcpBudget) return false;
        tcpBytes += bytes;
        metrics.add("tcp.bytes." + direction, bytes);
        metrics.max("tcp.peak", tcpBytes);
        return true;
    }

    public synchronized void releaseTcp(String direction, int bytes) {
        tcpBytes -= bytes;
        metrics.add("tcp.bytes." + direction, -bytes);
        if (bytes == 0 || tcpWaiters.isEmpty() || wakeScheduled || closed) return;
        wakeScheduled = true;
        connection.eventLoop().execute(() -> {
            wakeScheduled = false;
            List<Runnable> waiting = List.copyOf(tcpWaiters);
            tcpWaiters.clear();
            for (Runnable waiter : waiting) waiter.run();
        });
    }

    public synchronized void waitForTcp(Runnable waiter) {
        tcpWaiters.add(waiter);
    }

    public synchronized void cancelTcpWait(Runnable waiter) {
        tcpWaiters.remove(waiter);
    }

    public synchronized boolean reserveDatagram(UdpAssociation association, int bytes) {
        if (association.udpPackets >= limits.udpAssociationPackets
                || association.udpBytes + bytes > limits.udpAssociationBytes) {
            metrics.count("udp.drop.association_limit");
            return false;
        }
        if (udpPackets >= limits.udpSessionPackets || udpBytes + bytes > limits.udpSessionBytes) {
            metrics.count("udp.drop.session_limit");
            return false;
        }
        ++udpPackets;
        ++association.udpPackets;
        udpBytes += bytes;
        association.udpBytes += bytes;
        metrics.add("udp.packets", 1);
        metrics.add("udp.bytes", bytes);
        metrics.addTotal("total.bytes", bytes);
        metrics.addTotal("total.udp.bytes", bytes);
        metrics.max("udp.peak.bytes", udpBytes);
        return true;
    }

    public synchronized void releaseDatagram(UdpAssociation association, int bytes) {
        --udpPackets;
        --association.udpPackets;
        udpBytes -= bytes;
        association.udpBytes -= bytes;
        metrics.add("udp.packets", -1);
        metrics.add("udp.bytes", -bytes);
    }

    public TunnelConnection.SendResult sendDatagram(long streamId, ByteBuf payload) {
        if (connection == null || closed) return TunnelConnection.SendResult.CLOSED;
        return connection.sendDatagram(streamId, payload);
    }

    /** 数据报按 streamId 路由到对应的 UDP 关联。R06 */
    public void onDatagram(long streamId, ByteBuf packet) {
        try {
            if (closed) return;
            ServerFlow flow = flows.get(streamId);
            if (!(flow instanceof UdpAssociation)) {
                metrics.count("udp.drop.unknown");
                return;
            }
            ((UdpAssociation) flow).receiveDatagram(packet.retainedSlice());
        } finally {
            packet.release();
        }
    }

    public void drain() {
        List<ServerFlow> snapshot;
        synchronized (this) {
            if (closed || draining) return;
            draining = true;
            snapshot = List.copyOf(allFlows);
        }
        bindings.remove(this, true);
        for (ServerFlow flow : snapshot) {
            if (flow.udp() || !flow.ready()) flow.finish("draining", true);
        }
        boolean stop;
        synchronized (this) {
            stop = closed || tcp == 0;
            if (!stop && drainDeadline == null) {
                drainDeadline = runtime.after(connection.eventLoop(), limits.drainMillis, () -> close("drain_timeout"));
            }
        }
        if (stop) close("stopped");
    }

    public void close(String reason) {
        List<ServerFlow> snapshot;
        TunnelChannel controlChannel;
        TunnelConnection connectionChannel;
        synchronized (this) {
            if (closed) return;
            closed = true;
            metrics.count("session.close." + reason);
            metrics.add("sessions", -1);
            runtime.cancel(deadline);
            runtime.cancel(heartbeat);
            runtime.cancel(drainDeadline);
            snapshot = List.copyOf(allFlows);
            controlChannel = control;
            connectionChannel = connection;
        }
        registry.remove(clientId, this);
        bindings.remove(this, false);
        for (ServerFlow flow : snapshot) flow.finish(reason, false);
        if (controlChannel != null) controlChannel.close();
        if (connectionChannel != null) connectionChannel.close();
        System.out.println("session=" + sessionId + " close=" + reason
                + (clientId == null ? "" : " client=" + clientId));
    }

    public TunnelConnection connection() {
        return connection;
    }

    /** 把任务投递回本连接 EventLoop；访客监听线程与连接线程解耦。R09 */
    public void execute(Runnable task) {
        connection.eventLoop().execute(task);
    }

    public Settings.Limits limits() {
        return limits;
    }

    public Runtime runtime() {
        return runtime;
    }

    public Metrics metrics() {
        return metrics;
    }

    public String id() {
        return sessionId;
    }

    public String clientId() {
        return clientId;
    }

    public int datagramLimit() {
        return connection == null ? 0 : connection.datagramLimit();
    }

    public boolean closed() {
        return closed;
    }

    public boolean draining() {
        return draining;
    }

    /** 面板快照：不可变值对象；由 {@link #snapshot()} 在连接 EventLoop 上构造。R10 */
    public static final class Snapshot {
        public final String sessionId;
        public final String clientId;
        public final String state;
        public final String eventLoop;
        public final boolean draining;
        public final int datagramLimit;
        public final int activeTcp;
        public final int activeUdp;
        public final int opening;
        public final int flows;
        public final int tcpBytes;
        public final int udpPackets;
        public final int udpBytes;

        Snapshot(String sessionId, String clientId, String state, String eventLoop, boolean draining,
                 int datagramLimit, int activeTcp, int activeUdp, int opening, int flows,
                 int tcpBytes, int udpPackets, int udpBytes) {
            this.sessionId = sessionId;
            this.clientId = clientId;
            this.state = state;
            this.eventLoop = eventLoop;
            this.draining = draining;
            this.datagramLimit = datagramLimit;
            this.activeTcp = activeTcp;
            this.activeUdp = activeUdp;
            this.opening = opening;
            this.flows = flows;
            this.tcpBytes = tcpBytes;
            this.udpPackets = udpPackets;
            this.udpBytes = udpBytes;
        }

        /** 采集超时或 EventLoop 已终止时的降级值。R10 */
        public static Snapshot unknown() {
            return new Snapshot(null, null, "UNKNOWN", "unavailable", false,
                    0, 0, 0, 0, 0, 0, 0, 0);
        }
    }

    /** 把读取投递回连接 EventLoop；关闭后线程池已终止时返回 CLOSED。R10 */
    public CompletionStage<Snapshot> snapshot() {
        CompletableFuture<Snapshot> result = new CompletableFuture<>();
        try {
            connection.eventLoop().execute(() -> result.complete(snapshotNow()));
        } catch (RejectedExecutionException error) {
            result.complete(snapshotNow());
        }
        return result;
    }

    private synchronized Snapshot snapshotNow() {
        String state = closed ? "CLOSED"
                : draining ? "DRAINING"
                : ready ? "READY"
                : sessionId == null ? "AUTHENTICATING" : "REGISTERING";
        return new Snapshot(sessionId, clientId, state, connection.eventLoop().toString(), draining,
                datagramLimit(), tcp, udp, opening, flows.size(), tcpBytes, udpPackets, udpBytes);
    }
}
