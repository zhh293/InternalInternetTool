package tunnel.quic.client.session;

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.*;
import io.netty.handler.codec.quic.*;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.core.*;
import tunnel.quic.core.Flow;
import tunnel.quic.core.spi.Invoker;
import tunnel.quic.protocol.Wire;
import tunnel.quic.transport.quic.Transport;
import tunnel.quic.transport.quic.UdpSocket;
import javax.net.ssl.SSLHandshakeException;
import java.util.concurrent.*;

public final class TunnelClient {
    private enum State { DISCONNECTED, CONNECTING, AUTHENTICATING, REGISTERING, READY, BACKOFF, FAILED }

    private final Settings.Client config;
    private final Transport transport;
    private final QuicSslContext tls;
    private final Invoker invoker;
    private final Metrics metrics = new Metrics();
    private State state = State.DISCONNECTED;
    private Peer active;
    private Channel socket;
    private Timeout retry;
    private int attempts;
    private boolean stopping;
    private final CompletableFuture<Void> readyFirst = new CompletableFuture<>();

    public TunnelClient(Settings.Client config, Transport transport) throws Exception {
        this.config = config;
        this.transport = transport;
        tls = Transport.clientTls(config.publicKey);
        invoker = new Invoker(config.limits.filters);
    }

    public CompletionStage<Void> start() {
        transport.loop.execute(this::attempt);
        return readyFirst;
    }

    private void transition(State next) {
        state = next;
        System.out.println("client=" + config.id + " state=" + next + (active != null && active.id != null
                ? " session=" + active.id : ""));
    }

    private void attempt() {
        if (stopping || active != null || state == State.FAILED) return;
        retry = null;
        Peer peer = new Peer();
        active = peer;
        transition(State.CONNECTING);
        peer.connectDeadline = transport.after(config.limits.loginMillis, () -> peer.close("connect_timeout"));
        Operations.invoke(transport, invoker,
                new Invoker.Context(Invoker.Operation.CONNECT, config.endpoint.toString(), config.id, null), () -> {
            if (peer.closed) return CompletableFuture.failedFuture(new IllegalStateException("expired connection"));
            if (socket != null) return connect(peer);
            ChannelFuture bind = transport.clientSocket(config, tls);
            return Operations.netty(bind, bind::channel).thenCompose(ch -> {
                if (stopping || peer.closed) {
                    ch.close();
                    return CompletableFuture.failedFuture(new IllegalStateException("expired socket"));
                }
                socket = ch;
                return connect(peer);
            });
        }).whenComplete((quic, failure) -> {
            if (peer.closed) {
                if (quic != null) quic.close();
                return;
            }
            peer.connectDeadline.cancel();
            if (failure != null) {
                failOrRetry(peer, failure);
                return;
            }
            peer.attach(quic);
            transition(State.AUTHENTICATING);
            quic.createStream(QuicStreamType.BIDIRECTIONAL, new ChannelInitializer<QuicStreamChannel>() {
                @Override protected void initChannel(QuicStreamChannel stream) {
                    Transport.streamOptions(stream, true);
                    peer.controlHandler(stream);
                }
            }).addListener(result -> {
                if (!result.isSuccess()) peer.close("control_stream_limit");
                else if (!peer.closed) peer.send(Wire.Type.LOGIN,
                        Wire.object().put("clientId", config.id).put("credential", config.credential));
            });
        });
    }

    private CompletionStage<QuicChannel> connect(Peer peer) {
        io.netty.util.concurrent.Future<QuicChannel> future = transport.connect(socket, config.endpoint, peer,
                new ChannelInitializer<QuicStreamChannel>() {
                    @Override protected void initChannel(QuicStreamChannel stream) { peer.dispatch(stream); }
                });
        return Operations.netty(future, future::getNow);
    }

    private void failOrRetry(Peer peer, Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SSLHandshakeException) {
                permanent(peer, "TLS_HANDSHAKE");
                return;
            }
        }
        peer.close("connect_failed");
    }

    private void permanent(Peer peer, String reason) {
        transition(State.FAILED);
        readyFirst.completeExceptionally(new IllegalStateException(reason));
        peer.close(reason);
    }

    private void reconnect() {
        if (retry != null || stopping || state == State.FAILED) return;
        long maximum = Math.min(5000, 200L << Math.min(attempts++, 5));
        long wait = ThreadLocalRandom.current().nextLong(maximum / 2, maximum + 1);
        transition(State.BACKOFF);
        metrics.count("reconnect");
        retry = transport.after(wait, this::attempt);
    }

    public CompletionStage<Void> stop() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        transport.loop.execute(() -> {
            stopping = true;
            if (retry != null) retry.cancel();
            if (active != null) active.drain();
            waitForDrain(result);
        });
        return result;
    }

    private void waitForDrain(CompletableFuture<Void> result) {
        if (active != null) transport.after(20, () -> waitForDrain(result));
        else if (socket == null) result.complete(null);
        else socket.close().addListener(f -> result.complete(null));
    }

    public CompletableFuture<String> metrics() {
        CompletableFuture<String> snapshot = new CompletableFuture<>();
        transport.loop.execute(() -> snapshot.complete("state=" + state + " " + metrics.snapshot()));
        return snapshot;
    }

    private final class Peer extends Session {
        private Timeout connectDeadline;
        private ObjectNode request;
        private Throwable handshakeFailure;

        Peer() { super(TunnelClient.this.transport, config.limits, TunnelClient.this.metrics); }

        @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            if (state == State.CONNECTING && !closed) handshakeFailure = cause;
            else super.exceptionCaught(ctx, cause);
        }

        @Override public void channelInactive(ChannelHandlerContext ctx) {
            if (state == State.CONNECTING && !closed && active == this) {
                if (handshakeFailure != null) failOrRetry(this, handshakeFailure);
            } else super.channelInactive(ctx);
        }

        @Override protected void controlFrame(Wire.Frame frame) {
            if (frame.type == Wire.Type.ERROR) {
                String reason = frame.string("code");
                if ("SESSION_BUSY".equals(reason)) close(reason);
                else permanent(this, reason);
                return;
            }
            if (state == State.AUTHENTICATING && frame.type == Wire.Type.LOGIN_OK) {
                id = frame.string("sessionId");
                authenticated();
                transition(State.REGISTERING);
                request = Wire.object().put("seq", 1);
                ArrayNode mappings = request.putArray("mappings");
                for (Settings.Mapping mapping : config.mappings.values()) {
                    mappings.addObject().put("id", mapping.id).put("protocol", mapping.protocol)
                            .put("remotePort", mapping.remotePort);
                }
                Operations.invoke(transport, invoker,
                        new Invoker.Context(Invoker.Operation.REGISTER, config.endpoint.toString(), config.id, id), () -> {
                    if (closed || draining) return CompletableFuture.failedFuture(new IllegalStateException("expired registration"));
                    return Operations.netty(Wire.send(control, Wire.Type.REGISTER, request), () -> null);
                }).whenComplete((ignored, failure) -> {
                    if (failure != null) close("register_write");
                });
            } else if (state == State.REGISTERING && frame.type == Wire.Type.REGISTER_OK && request.equals(frame.body)) {
                registered();
                attempts = 0;
                transition(State.READY);
                readyFirst.complete(null);
            } else close("control_protocol");
        }

        @Override protected void onClose(String reason) {
            if (connectDeadline != null) connectDeadline.cancel();
            if (active != this) return;
            System.out.println("client=" + config.id + " close=" + reason + (id == null ? "" : " session=" + id));
            active = null;
            reconnect();
        }

        private void dispatch(QuicStreamChannel stream) {
            if (closed || draining || id == null || active != this
                    || (state != State.REGISTERING && state != State.READY)
                    || stream.type() != QuicStreamType.BIDIRECTIONAL) {
                stream.shutdown(1).addListener(f -> stream.close());
                return;
            }
            Transport.streamOptions(stream, true);
            Wire.Decoder decoder = new Wire.Decoder(true);
            stream.pipeline().addLast(decoder, new SimpleChannelInboundHandler<Wire.Frame>() {
                private Flow flow;
                private final Timeout firstFrame = transport.after(limits.openMillis, () -> {
                    if (flow == null && stream.isOpen()) stream.shutdown(1).addListener(f -> stream.close());
                });

                @Override protected void channelRead0(ChannelHandlerContext ctx, Wire.Frame frame) {
                    firstFrame.cancel();
                    if (frame.type != Wire.Type.OPEN || flow != null
                            || Wire.streamId(frame.string("streamId")) != stream.streamId()) {
                        exceptionCaught(ctx, new IllegalArgumentException("invalid OPEN"));
                        return;
                    }
                    Settings.Mapping mapping = config.mappings.get(frame.string("id"));
                    if (mapping == null || !mapping.protocol.equals(frame.string("protocol"))
                            || mapping.udp() && datagramLimit == 0) {
                        sendError(Wire.Error.UNKNOWN_MAPPING);
                        return;
                    }
                    Flow candidate = new Flow(Peer.this, mapping, false);
                    if (!admit(candidate)) {
                        sendError(Wire.Error.CAPACITY);
                        return;
                    }
                    flow = candidate;
                    flow.start(() -> {});
                    flow.attach(stream);
                    flow.adoptedHandshake(decoder, this);
                    prepare(flow);
                }

                private void sendError(Wire.Error error) {
                    metrics.count("open.error." + error);
                    Wire.send(stream, Wire.Type.OPEN_ERR, Wire.object().put("code", error.name()))
                            .addListener(f -> stream.shutdownOutput().addListener(done -> stream.close()));
                }

                @Override public void channelInactive(ChannelHandlerContext ctx) {
                    firstFrame.cancel();
                    if (flow != null) flow.finish("opening_closed", false);
                }

                @Override public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
                    if (event == ChannelInputShutdownEvent.INSTANCE) exceptionCaught(ctx, new IllegalStateException("early FIN"));
                    else ctx.fireUserEventTriggered(event);
                }

                @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                    firstFrame.cancel();
                    if (flow != null) flow.finish("open_protocol", true);
                    else stream.shutdown(1).addListener(f -> stream.close());
                }
            });
        }

        private void prepare(Flow flow) {
            try {
                transport.preparation.execute(() -> {
                    Bootstrap local = new Bootstrap().group(transport.group).option(ChannelOption.AUTO_READ, false)
                            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, limits.openMillis);
                    if (flow.udp) {
                        local.channelFactory(UdpSocket::open).handler(new SimpleChannelInboundHandler<DatagramPacket>() {
                            @Override protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) {
                                if (flow.mapping.local.equals(packet.sender())) flow.sendDatagram(packet.content().retain());
                            }
                            @Override public void channelInactive(ChannelHandlerContext ctx) { flow.finish("udp_socket_closed", true); }
                            @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                metrics.count("udp.socket_error");
                            }
                        });
                    } else {
                        local.channel(NioSocketChannel.class).option(ChannelOption.ALLOW_HALF_CLOSURE, true)
                                .option(ChannelOption.TCP_NODELAY, true)
                                .option(ChannelOption.SO_SNDBUF, 4 * Transport.CHUNK)
                                .option(ChannelOption.SO_RCVBUF, 4 * Transport.CHUNK)
                                .option(ChannelOption.WRITE_BUFFER_WATER_MARK, Transport.WATERMARK)
                                .option(ChannelOption.RCVBUF_ALLOCATOR,
                                        new FixedRecvByteBufAllocator(Transport.CHUNK).maxMessagesPerRead(1))
                                .handler(new ChannelInboundHandlerAdapter());
                    }
                    transport.loop.execute(() -> dial(flow, local));
                });
            } catch (RejectedExecutionException error) {
                flow.reject(Wire.Error.CAPACITY);
            }
        }

        private void dial(Flow flow, Bootstrap local) {
            if (closed || draining || flow.closed || active != this || flows.get(flow.stream.streamId()) != flow) return;
            ChannelFuture dial = flow.udp ? local.bind(0) : local.connect(flow.mapping.local);
            flow.local = dial.channel();
            dial.addListener(f -> {
                if (closed || flow.closed || active != this || flows.get(flow.stream.streamId()) != flow) {
                    dial.channel().close();
                } else if (f.isSuccess()) {
                    flow.accept();
                } else {
                    flow.reject(f.cause() instanceof ConnectTimeoutException
                            ? Wire.Error.CONNECT_TIMEOUT : Wire.Error.CONNECT_FAILED);
                }
            });
        }
    }
}

