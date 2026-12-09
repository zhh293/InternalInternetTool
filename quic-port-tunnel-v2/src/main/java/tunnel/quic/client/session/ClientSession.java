package tunnel.quic.client.session;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoop;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicConnectionPathStats;
import io.netty.handler.codec.quic.QuicDatagramExtensionEvent;
import io.netty.handler.codec.quic.QuicSslContext;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamType;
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
import tunnel.quic.transport.quic.NettyClient;
import tunnel.quic.transport.quic.NettyFutures;
import tunnel.quic.transport.quic.QuicChannelAdapter;
import tunnel.quic.transport.quic.Tls;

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
    private final NettyClient netty;
    private final Invoker invoker;
    private volatile long generation;
    private volatile State state = State.DISCONNECTED;

    private QuicChannel connection;
    private Channel socket;
    private Channel control;
    private DispatchHandler dispatch;
    private MuxPool muxPool;
    private String sessionId;
    private int datagramLimit;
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
    private Throwable handshakeFailure;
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
        QuicSslContext tls = Tls.client(config.publicKey);
        this.netty = new NettyClient(runtime, tls, config.limits);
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
        handshakeFailure = null;
        transition(State.CONNECTING);
        deadline = runtime.after(loop, config.limits.loginMillis, () -> closeGeneration(gen, "connect_timeout"));
        try {
            runtime.submit(() -> invoker.invoke(
                    new Invoker.Context(Invoker.Operation.CONNECT, config.endpoint.toString(), config.id, null),
                    () -> connectTerminal(gen)
            ).whenComplete((quic, error) -> loop.execute(() -> connected(gen, quic, error))));
        } catch (RejectedExecutionException error) {
            loop.execute(() -> closeGeneration(gen, "connect_rejected"));
        }
    }

    private CompletionStage<QuicChannel> connectTerminal(long gen) {
        if (!isCurrent(gen)) return CompletableFuture.failedFuture(new IllegalStateException("expired attempt"));
        if (socket != null) return connectQuic(gen);
        ChannelFuture bind = netty.socket(loop);
        return NettyFutures.complete(bind, bind::channel).thenCompose(channel -> {
            if (!isCurrent(gen) || stopping) {
                channel.close();
                return CompletableFuture.failedFuture(new IllegalStateException("expired socket"));
            }
            socket = channel;
            return connectQuic(gen);
        });
    }

    private CompletionStage<QuicChannel> connectQuic(long gen) {
        io.netty.util.concurrent.Future<QuicChannel> future = netty.connect(socket, config.endpoint,
                new ConnectionHandler(gen),
                new ChannelInitializer<QuicStreamChannel>() {
                    @Override
                    protected void initChannel(QuicStreamChannel stream) {
                        DispatchHandler handler = dispatch;
                        if (handler == null || !isCurrent(gen) || !acceptsStreams()) {
                            stream.shutdown(1).addListener(ignored -> stream.close());
                        } else {
                            handler.onStream(stream);
                        }
                    }
                });
        return NettyFutures.complete(future, future::getNow);
    }

    private void connected(long gen, QuicChannel quic, Throwable error) {
        if (gen != generation || stopping) {
            if (quic != null) quic.close();
            return;
        }
        runtime.cancel(deadline);
        deadline = null;
        if (error != null) {
            failOrRetry(gen, error);
            return;
        }
        connection = quic;
        transition(State.AUTHENTICATING);
        lastActivity = System.nanoTime();
        pathStats();
        quic.createStream(QuicStreamType.BIDIRECTIONAL, new ChannelInitializer<QuicStreamChannel>() {
            @Override
            protected void initChannel(QuicStreamChannel stream) {
                QuicChannelAdapter.stream(stream, config.limits, true);
                control = stream;
                installControl(gen);
            }
        }).addListener(done -> {
            if (!done.isSuccess()) {
                closeGeneration(gen, "control_stream_limit");
            } else if (isCurrent(gen) && !stopping) {
                Codec.send(control, ControlMessage.login(config.id, config.credential));
            }
        });
    }

    private void pathStats() {
        long interval = Long.getLong("tunnel.pathstats.ms", 0L);
        if (interval <= 0 || connection == null) return;
        connection.collectPathStats(0).addListener(done -> {
            if (done.isSuccess()) {
                QuicConnectionPathStats stats = (QuicConnectionPathStats) done.getNow();
                System.out.println("pathstats role=client rtt=" + stats.rtt()
                        + " cwnd=" + stats.cwnd() + " delivery=" + stats.deliveryRate()
                        + " sent=" + stats.sent() + " recv=" + stats.recv()
                        + " lost=" + stats.lost() + " retrans=" + stats.retrans()
                        + " pmtu=" + stats.pmtu());
            }
            if (connection != null) runtime.after(loop, interval, this::pathStats);
        });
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
            if (!message.datagram) datagramLimit = 0;
            transition(State.REGISTERING);
            muxPool = new MuxPool(this);
            dispatch = new DispatchHandler(this, gen, muxPool);
            connection.pipeline().addLast(dispatch);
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
        if (socket != null) socket.close();
        control = null;
        connection = null;
        socket = null;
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

    public QuicChannel connection() {
        return connection;
    }

    public String id() {
        return sessionId;
    }

    public int datagramLimit() {
        return datagramLimit;
    }

    void datagramLimit(int limit) {
        datagramLimit = limit;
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

    private final class ConnectionHandler extends ChannelInboundHandlerAdapter {
        private final long gen;

        ConnectionHandler(long gen) {
            this.gen = gen;
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext context, Object event) {
            if (event instanceof QuicDatagramExtensionEvent) {
                datagramLimit = ((QuicDatagramExtensionEvent) event).maxLength();
            }
            context.fireUserEventTriggered(event);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            if (state == State.CONNECTING && isCurrent(gen)) handshakeFailure = cause;
            else closeGeneration(gen, "quic_error");
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            if (state == State.CONNECTING && isCurrent(gen) && handshakeFailure != null) {
                failOrRetry(gen, handshakeFailure);
            } else {
                closeGeneration(gen, "quic_closed");
            }
        }
    }
}
