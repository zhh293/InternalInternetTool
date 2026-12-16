package tunnel.quic.client.session;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoop;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.client.mux.MuxPool;
import tunnel.quic.core.Metrics;
import tunnel.quic.core.spi.Invoker;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.ControlMessage;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.protocol.MappingSpec;
import tunnel.quic.transport.TunnelChannel;
import tunnel.quic.transport.TunnelClient;
import tunnel.quic.transport.TunnelConnection;
import tunnel.quic.transport.TunnelTransports;
import tunnel.quic.transport.quic.NettyFutures;

import javax.net.ssl.SSLHandshakeException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 客户端会话：登录、注册、心跳、重连和每代连接的所有权。R01/R03/R07
 */
public final class ClientSession {
    public enum State {
        DISCONNECTED,
        CONNECTING,
        AUTHENTICATING,
        REGISTERING,
        READY,
        BACKOFF,
        STOPPED,
        FAILED
    }

    private final Settings.Client config;
    private final Runtime runtime;
    private final EventLoop loop;
    private final int link;
    private final Metrics metrics;
    private final TunnelClient transport;
    private final Invoker invoker;
    private volatile long generation;
    private volatile State state = State.DISCONNECTED;

    private TunnelConnection connection;
    private TunnelChannel control;
    private DispatchHandler dispatch;
    private MuxPool muxPool;
    private String sessionId;
    private long lastActivity;
    private long pendingPing;
    private long pingSequence;
    private Timeout deadline;
    private Timeout heartbeat;
    private Timeout retry;
    private Timeout drainDeadline;
    private int attempts;
    private boolean stopping;
    private boolean draining;
    private boolean failed;
    private boolean closing;
    private long registerSeq;
    private List<MappingSpec> registerMappings;
    private final CompletableFuture<Void> readyFirst = new CompletableFuture<>();
    private CompletableFuture<Void> stopFuture;

    public ClientSession(Settings.Client config, Runtime runtime) throws Exception {
        this(config, runtime, runtime.loop, 0);
    }

    /** 一条连接绑定一个 EventLoop；连接内状态只在该线程修改。R09 */
    public ClientSession(Settings.Client config, Runtime runtime, EventLoop loop, int link) throws Exception {
        this.config = config;
        this.runtime = runtime;
        this.loop = loop;
        this.link = link;
        this.metrics = runtime.metrics;
        this.transport = TunnelTransports.client(config, runtime);
        this.invoker = new Invoker(config.limits.filters);
    }

    public CompletionStage<Void> start() {
        loop.execute(this::attempt);
        return readyFirst;
    }

    private void attempt() {
        if (stopping || failed || connection != null || retry != null) return;
        final long gen = ++generation;
        retry = null;
        transition(State.CONNECTING);
        deadline = runtime.after(loop, config.limits.loginMillis, () -> closeGeneration(gen, "connect_timeout"));
        try {
            runtime.submit(() -> invoker.invoke(
                    new Invoker.Context(Invoker.Operation.CONNECT, config.endpoint.toString(), config.id, null),
                    () -> connectTerminal(gen)
            ).whenComplete((link, error) -> loop.execute(() -> connected(gen, link, error))));
        } catch (RejectedExecutionException error) {
            loop.execute(() -> closeGeneration(gen, "connect_rejected"));
        }
    }

    private CompletionStage<TunnelConnection> connectTerminal(long gen) {
        if (!isCurrent(gen)) return CompletableFuture.failedFuture(new IllegalStateException("expired attempt"));
        return transport.connect(config.endpoint, loop);
    }

    private void connected(long gen, TunnelConnection connected, Throwable error) {
        if (gen != generation || stopping) {
            if (connected != null) connected.close();
            return;
        }
        runtime.cancel(deadline);
        deadline = null;
        if (error != null) {
            failOrRetry(gen, error);
            return;
        }
        connection = connected;
        connected.streamHandler(stream -> {
            DispatchHandler handler = dispatch;
            if (handler == null || !isCurrent(gen) || !acceptsStreams()) {
                stream.shutdown(1).addListener(ignored -> stream.close());
            } else {
                handler.onStream(stream);
            }
        });
        connected.datagramHandler((streamId, payload) -> {
            DispatchHandler handler = dispatch;
            if (handler == null || !isCurrent(gen)) {
                payload.release();
            } else {
                handler.onDatagram(streamId, payload);
            }
        });
        connected.closeHandler(cause -> loop.execute(() ->
                closeGeneration(gen, cause == null ? "transport_closed" : "transport_error")));
        transition(State.AUTHENTICATING);
        lastActivity = System.nanoTime();
        connected.pathStats();
        connected.openStream().whenComplete((stream, failure) -> loop.execute(() -> {
            if (failure != null) {
                closeGeneration(gen, "control_stream_limit");
            } else if (!isCurrent(gen) || stopping) {
                stream.close();
            } else {
                control = stream;
                installControl(gen);
                Codec.send(control, ControlMessage.login(config.id, config.credential));
            }
        }));
    }

    private void installControl(long gen) {
        control.pipeline().addLast(new Codec.Decoder(Codec.Scope.CONTROL),
                new SimpleChannelInboundHandler<ControlMessage>() {
                    @Override
                    protected void channelRead0(ChannelHandlerContext context, ControlMessage message) {
                        if (!isCurrent(gen) || closing) return;
                        lastActivity = System.nanoTime();
                        if (message.type == ControlMessage.Type.PING) {
                            Codec.send(control, ControlMessage.pong(message.seq));
                            return;
                        }
                        if (message.type == ControlMessage.Type.PONG) {
                            if (pendingPing != 0 && message.seq == pendingPing) pendingPing = 0;
                            return;
                        }
                        onControl(gen, message);
                    }

                    @Override
                    public void channelInactive(ChannelHandlerContext context) {
                        closeGeneration(gen, "control_closed");
                    }

                    @Override
                    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
                        closeGeneration(gen, "control_protocol");
                    }
                });
    }

    private void onControl(long gen, ControlMessage message) {
        if (message.type == ControlMessage.Type.ERROR) {
            ErrorCode code = message.error;
            String reason = code.name() + (message.mappingId == null ? "" : ":" + message.mappingId);
            if (code == ErrorCode.SESSION_BUSY) closeGeneration(gen, reason);
            else permanent(gen, reason);
            return;
        }
        if (state == State.AUTHENTICATING && message.type == ControlMessage.Type.LOGIN_OK) {
            sessionId = message.sessionId;
            transition(State.REGISTERING);
            muxPool = new MuxPool(this);
            dispatch = new DispatchHandler(this, gen, muxPool);
            scheduleHeartbeat(gen);
            register(gen);
            return;
        }
        if (state == State.REGISTERING && message.type == ControlMessage.Type.REGISTER_OK
                && message.seq == registerSeq && message.mappings.equals(registerMappings)) {
            runtime.cancel(deadline);
            deadline = null;
            state = State.READY;
            attempts = 0;
            System.out.println("client=" + config.id + " state=READY session=" + sessionId + " link=" + link
                    + " thread=" + Thread.currentThread().getName());
            readyFirst.complete(null);
            return;
        }
        closeGeneration(gen, "control_protocol");
    }

    private void register(long gen) {
        registerSeq = 1;
        List<MappingSpec> mappings = new ArrayList<>();
        for (Settings.Mapping mapping : config.mappings.values()) mappings.add(mapping.spec);
        registerMappings = List.copyOf(mappings);
        ControlMessage request = ControlMessage.register(registerSeq, registerMappings);
        try {
            runtime.submit(() -> invoker.invoke(
                    new Invoker.Context(Invoker.Operation.REGISTER, config.endpoint.toString(), config.id, sessionId),
                    () -> {
                        if (!isCurrent(gen)) {
                            return CompletableFuture.failedFuture(new IllegalStateException("expired registration"));
                        }
                        return NettyFutures.complete(Codec.send(control, request), () -> null);
                    }
            ).whenComplete((ignored, error) -> {
                if (error != null) loop.execute(() -> closeGeneration(gen, "register_write"));
            }));
        } catch (RejectedExecutionException error) {
            closeGeneration(gen, "register_rejected");
        }
    }

    private void scheduleHeartbeat(long gen) {
        heartbeat = runtime.after(loop, config.limits.heartbeatMillis, () -> {
            if (!isCurrent(gen) || state == State.STOPPED || state == State.BACKOFF || state == State.FAILED) return;
            long idle = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - lastActivity);
            if (idle >= config.limits.deadMillis) {
                closeGeneration(gen, "heartbeat_timeout");
                return;
            }
            if (idle >= config.limits.heartbeatMillis && pendingPing == 0) {
                pendingPing = ++pingSequence;
                Codec.send(control, ControlMessage.ping(pendingPing));
            }
            scheduleHeartbeat(gen);
        });
    }

    private void failOrRetry(long gen, Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SSLHandshakeException) {
                permanent(gen, "TLS_HANDSHAKE");
                return;
            }
        }
        closeGeneration(gen, "connect_failed");
    }

    private void permanent(long gen, String reason) {
        if (gen != generation) return;
        failed = true;
        transition(State.FAILED);
        readyFirst.completeExceptionally(new IllegalStateException(reason));
        closeGeneration(gen, reason);
    }

    /**
     * 关闭当前代连接。代次先自增，使旧连接的所有迟到回调失效。R07
     */
    public void closeGeneration(long gen, String reason) {
        if (gen != generation || closing) return;
        closing = true;
        generation++;
        State previous = state;
        state = stopping ? State.STOPPED : (failed ? State.FAILED : State.DISCONNECTED);
        System.out.println("client=" + config.id + " close=" + reason
                + (sessionId == null ? "" : " session=" + sessionId) + " link=" + link);
        runtime.cancel(deadline);
        runtime.cancel(heartbeat);
        runtime.cancel(drainDeadline);
        deadline = null;
        heartbeat = null;
        drainDeadline = null;
        pendingPing = 0;
        MuxPool pool = muxPool;
        muxPool = null;
        dispatch = null;
        if (pool != null) pool.closeAll(reason);
        if (control != null) control.close();
        if (connection != null) connection.close();
        control = null;
        connection = null;
        sessionId = null;
        closing = false;
        if (stopping) {
            if (stopFuture != null) stopFuture.complete(null);
        } else if (!failed && previous != State.FAILED) {
            reconnect();
        }
    }

    private void reconnect() {
        if (retry != null || stopping || failed) return;
        long maximum = Math.min(5000, 200L << Math.min(attempts++, 5));
        long wait = ThreadLocalRandom.current().nextLong(maximum / 2, maximum + 1);
        state = State.BACKOFF;
        System.out.println("client=" + config.id + " state=BACKOFF link=" + link);
        metrics.count("reconnect");
        retry = runtime.after(loop, wait, () -> {
            retry = null;
            attempt();
        });
    }

    public CompletionStage<Void> stop() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        loop.execute(() -> {
            stopping = true;
            draining = true;
            runtime.cancel(retry);
            retry = null;
            stopFuture = result;
            if (muxPool == null) {
                closeGeneration(generation, "stopped");
                result.complete(null);
                return;
            }
            muxPool.drain();
            if (muxPool.activeTcp() == 0) {
                closeGeneration(generation, "stopped");
                result.complete(null);
            } else {
                drainDeadline = runtime.after(loop, config.limits.drainMillis,
                        () -> closeGeneration(generation, "drain_timeout"));
            }
        });
        return result;
    }

    public void muxesDrained() {
        if (closing || !draining || muxPool == null) return;
        loop.execute(() -> {
            if (draining && muxPool != null && muxPool.activeTcp() == 0) {
                closeGeneration(generation, "stopped");
            }
        });
    }

    public CompletableFuture<String> snapshotMetrics() {
        CompletableFuture<String> snapshot = new CompletableFuture<>();
        loop.execute(() -> snapshot.complete("state=" + state + " link=" + link + " " + metrics.snapshot()));
        return snapshot;
    }

    public Metrics metrics() {
        return metrics;
    }

    /** 面板快照：不可变值对象；由 {@link #snapshot()} 在连接 EventLoop 上构造。R10 */
    public static final class Snapshot {
        public final int link;
        public final State state;
        public final String sessionId;
        public final long generation;
        public final int attempts;
        public final boolean draining;
        public final int datagramLimit;
        public final String eventLoop;
        public final int activeTcp;
        public final int activeUdp;
        public final int opening;
        public final int muxes;
        public final int tcpBytes;
        public final int udpPackets;
        public final int udpBytes;

        Snapshot(int link, State state, String sessionId, long generation, int attempts,
                 boolean draining, int datagramLimit, String eventLoop, int activeTcp, int activeUdp,
                 int opening, int muxes, int tcpBytes, int udpPackets, int udpBytes) {
            this.link = link;
            this.state = state;
            this.sessionId = sessionId;
            this.generation = generation;
            this.attempts = attempts;
            this.draining = draining;
            this.datagramLimit = datagramLimit;
            this.eventLoop = eventLoop;
            this.activeTcp = activeTcp;
            this.activeUdp = activeUdp;
            this.opening = opening;
            this.muxes = muxes;
            this.tcpBytes = tcpBytes;
            this.udpPackets = udpPackets;
            this.udpBytes = udpBytes;
        }

        public static Snapshot unknown(int link) {
            return new Snapshot(link, State.FAILED, null, 0, 0, false, 0, "unavailable",
                    0, 0, 0, 0, 0, 0, 0);
        }
    }

    /** 把读取投递回本连接 EventLoop，避免面板线程直接读取会话字段。R10 */
    public CompletionStage<Snapshot> snapshot() {
        CompletableFuture<Snapshot> result = new CompletableFuture<>();
        try {
            loop.execute(() -> {
                MuxPool pool = muxPool;
                result.complete(new Snapshot(link, state, sessionId, generation, attempts, draining,
                        datagramLimit(), loop.toString(),
                        pool == null ? 0 : pool.activeTcp(),
                        pool == null ? 0 : pool.activeUdp(),
                        pool == null ? 0 : pool.opening(),
                        pool == null ? 0 : pool.size(),
                        pool == null ? 0 : pool.tcpBytes(),
                        pool == null ? 0 : pool.udpPackets(),
                        pool == null ? 0 : pool.udpBytes()));
            });
        } catch (RejectedExecutionException error) {
            result.complete(Snapshot.unknown(link));
        }
        return result;
    }

    public Runtime runtime() {
        return runtime;
    }

    /** 本连接固定的事件循环。R09 */
    public EventLoop loop() {
        return loop;
    }

    public int link() {
        return link;
    }

    public State state() {
        return state;
    }

    /** 把任务投递回本连接 EventLoop；连接内状态只在这里修改。R09 */
    public void execute(Runnable task) {
        loop.execute(task);
    }

    public Timeout after(long millis, Runnable callback) {
        return runtime.after(loop, millis, callback);
    }

    public Settings.Limits limits() {
        return config.limits;
    }

    public TunnelConnection connection() {
        return connection;
    }

    public String id() {
        return sessionId;
    }

    public int datagramLimit() {
        return connection == null ? 0 : connection.datagramLimit();
    }

    public boolean draining() {
        return draining;
    }

    public boolean isCurrent(long gen) {
        return gen == generation && !stopping;
    }

    boolean acceptsStreams() {
        return !draining && (state == State.REGISTERING || state == State.READY);
    }

    Settings.Mapping mapping(String id) {
        return config.mappings.get(id);
    }

    private void transition(State next) {
        state = next;
        System.out.println("client=" + config.id + " state=" + next
                + (sessionId == null ? "" : " session=" + sessionId) + " link=" + link);
    }

}
