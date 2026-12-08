package tunnel.quic.server.session;

import com.fasterxml.jackson.databind.JsonNode;
import io.netty.channel.*;
import io.netty.handler.codec.quic.*;
import io.netty.util.AttributeKey;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.core.*;
import tunnel.quic.core.spi.Invoker;
import tunnel.quic.protocol.Wire;
import tunnel.quic.server.binding.BindingRegistry;
import tunnel.quic.transport.quic.Transport;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;

public final class TunnelServer {
    private static final AttributeKey<Peer> PEER = AttributeKey.valueOf(TunnelServer.class, "peer");
    private final Settings.Server config;
    private final Transport transport;
    private final QuicSslContext tls;
    private final BindingRegistry bindings;
    private final Invoker invoker;
    private final Map<String, Peer> identities = new HashMap<>();
    private final Set<Peer> peers = new HashSet<>();
    private final Metrics metrics = new Metrics();
    private Channel socket;
    private boolean stopping;

    public TunnelServer(Settings.Server config, Transport transport) throws Exception {
        this.config = config;
        this.transport = transport;
        tls = Transport.serverTls(config.identity);
        invoker = new Invoker(config.limits.filters);
        bindings = new BindingRegistry(config.bindAddress, transport);
    }

    public CompletionStage<Channel> start() {
        return Operations.invoke(transport, invoker,
                new Invoker.Context(Invoker.Operation.LISTEN, config.endpoint.toString(), null, null), () -> {
            if (stopping) return CompletableFuture.failedFuture(new IllegalStateException("stopping"));
            ChannelFuture listen = transport.listen(config, tls, new ChannelInitializer<QuicChannel>() {
                @Override protected void initChannel(QuicChannel ch) {
                    if (stopping || peers.size() >= config.limits.maxClients) {
                        ch.close();
                        return;
                    }
                    Peer peer = new Peer();
                    peers.add(peer);
                    ch.attr(PEER).set(peer);
                    ch.pipeline().addLast(peer);
                }
            }, new ChannelInitializer<QuicStreamChannel>() {
                @Override protected void initChannel(QuicStreamChannel stream) {
                    Peer peer = stream.parent().attr(PEER).get();
                    if (peer == null || peer.closed || peer.control != null
                            || stream.type() != QuicStreamType.BIDIRECTIONAL || stream.streamId() != 0) {
                        stream.shutdown(1).addListener(f -> stream.close());
                        return;
                    }
                    Transport.streamOptions(stream, true);
                    peer.controlHandler(stream);
                }
            });
            socket = listen.channel();
            return Operations.netty(listen, listen::channel);
        });
    }

    public CompletionStage<Void> stop() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        transport.loop.execute(() -> {
            stopping = true;
            for (Peer peer : List.copyOf(peers)) {
                peer.drain();
                bindings.remove(peer, true);
            }
            waitForDrain(result);
        });
        return result;
    }

    private void waitForDrain(CompletableFuture<Void> result) {
        if (!peers.isEmpty()) {
            transport.after(20, () -> waitForDrain(result));
        } else if (socket == null) result.complete(null);
        else socket.close().addListener(f -> result.complete(null));
    }

    public CompletableFuture<String> metrics() {
        CompletableFuture<String> snapshot = new CompletableFuture<>();
        transport.loop.execute(() -> snapshot.complete(metrics.snapshot()));
        return snapshot;
    }

    private final class Peer extends Session {
        private String clientId;
        private Settings.Permission permission;
        private boolean registeredOrPending, rejected;

        Peer() { super(TunnelServer.this.transport, config.limits, TunnelServer.this.metrics); }

        @Override protected void controlFrame(Wire.Frame frame) {
            if (rejected) return;
            if (id == null) {
                if (frame.type != Wire.Type.LOGIN) {
                    close("expected_login");
                    return;
                }
                login(frame);
                return;
            }
            if (frame.type != Wire.Type.REGISTER || registeredOrPending || draining) {
                error(frame.type == Wire.Type.REGISTER ? frame.number("seq") : 0, Wire.Error.BAD_STATE, null);
                return;
            }
            registeredOrPending = true;
            register(frame);
        }

        private void login(Wire.Frame frame) {
            String suppliedId = frame.string("clientId");
            Settings.Permission rule = config.permissions.get(suppliedId);
            if (rule == null || !MessageDigest.isEqual(rule.credential.getBytes(StandardCharsets.UTF_8),
                    frame.string("credential").getBytes(StandardCharsets.UTF_8))) {
                rejectLogin(Wire.Error.AUTH);
                return;
            }
            if (identities.putIfAbsent(suppliedId, this) != null) {
                rejectLogin(Wire.Error.SESSION_BUSY);
                return;
            }
            clientId = suppliedId;
            permission = rule;
            id = UUID.randomUUID().toString();
            authenticated();
            send(Wire.Type.LOGIN_OK, Wire.object().put("sessionId", id).put("datagram", datagramLimit > 0));
            System.out.println("session=" + id + " state=AUTHENTICATED client=" + clientId);
        }

        private void rejectLogin(Wire.Error code) {
            rejected = true;
            error(0, code, null);
        }

        private void register(Wire.Frame frame) {
            long seq = frame.number("seq");
            JsonNode list = frame.body.path("mappings");
            List<Settings.Mapping> mappings = new ArrayList<>();
            Set<String> ids = new HashSet<>();
            Set<String> keys = new HashSet<>();
            if (list.isEmpty() || list.size() > limits.mappings) {
                error(seq, Wire.Error.INVALID_MAPPING, null);
                return;
            }
            for (JsonNode entry : list) {
                String mappingId = entry.path("id").textValue();
                Settings.Mapping mapping;
                try {
                    mapping = new Settings.Mapping(mappingId, entry.path("protocol").textValue(),
                            entry.path("remotePort").intValue(), null);
                } catch (IllegalArgumentException invalid) {
                    error(seq, Wire.Error.INVALID_MAPPING, mappingId);
                    return;
                }
                if (!ids.add(mappingId) || !keys.add(mapping.protocol + ":" + mapping.remotePort)) {
                    error(seq, Wire.Error.CONFLICT, mappingId);
                    return;
                }
                if (!permission.allows(mapping)) {
                    error(seq, Wire.Error.FORBIDDEN, mappingId);
                    return;
                }
                if (mapping.udp() && datagramLimit == 0) {
                    error(seq, Wire.Error.UNSUPPORTED, mappingId);
                    return;
                }
                mappings.add(mapping);
            }
            Operations.invoke(transport, invoker,
                    new Invoker.Context(Invoker.Operation.BIND, config.endpoint.toString(), clientId, id), () -> bindings.bind(this, mappings))
                    .whenComplete((value, failure) -> {
                        if (closed || draining) return;
                        if (failure == null) {
                            registered();
                            send(Wire.Type.REGISTER_OK, frame.body);
                            System.out.println("session=" + id + " state=READY bindings=" + mappings.size());
                            for (Settings.Mapping mapping : mappings) {
                                System.out.println("session=" + id + " mapping=" + mapping.id
                                        + " protocol=" + mapping.protocol + " port=" + mapping.remotePort);
                            }
                        } else {
                            bindings.remove(this, false);
                            Throwable error = failure instanceof CompletionException ? failure.getCause() : failure;
                            if (error instanceof BindingRegistry.Failure) {
                                BindingRegistry.Failure bind = (BindingRegistry.Failure) error;
                                error(seq, bind.error, bind.mapping);
                            } else error(seq, Wire.Error.BIND_FAILED, null);
                        }
                    });
        }

        @Override protected void onClose(String reason) {
            bindings.remove(this, false);
            if (clientId != null) identities.remove(clientId, this);
            peers.remove(this);
            if (id != null) System.out.println("session=" + id + " close=" + reason);
        }
    }
}

