package tunnel.quic.server.binding;

import io.netty.bootstrap.*;
import io.netty.channel.*;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.*;
import io.netty.handler.codec.quic.*;
import tunnel.quic.bootstrap.Settings.Mapping;
import tunnel.quic.core.*;
import tunnel.quic.protocol.Wire;
import tunnel.quic.transport.quic.Transport;
import tunnel.quic.transport.quic.UdpSocket;
import java.net.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;

public final class BindingRegistry {
    private final InetAddress address;
    private final Transport transport;
    private final Map<String, Binding> reserved = new HashMap<>();

    public BindingRegistry(InetAddress address, Transport transport) {
        this.address = address;
        this.transport = transport;
    }

    public static final class Failure extends RuntimeException {
        public final Wire.Error error;
        public final String mapping;

        public Failure(Wire.Error error, String mapping) {
            super(error.name());
            this.error = error;
            this.mapping = mapping;
        }
    }

    public CompletableFuture<Void> bind(Session owner, List<Mapping> mappings) {
        List<Binding> batch = new ArrayList<>();
        for (Mapping mapping : mappings) {
            Binding binding = new Binding(owner, mapping);
            if (reserved.putIfAbsent(binding.key, binding) != null) {
                batch.forEach(Binding::close);
                return CompletableFuture.failedFuture(new Failure(Wire.Error.CONFLICT, mapping.id));
            }
            batch.add(binding);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        bindNext(owner, batch, 0, result);
        return result;
    }

    private void bindNext(Session owner, List<Binding> batch, int i, CompletableFuture<Void> result) {
        if (owner.closed || owner.draining) {
            batch.forEach(Binding::close);
            result.completeExceptionally(new Failure(Wire.Error.BAD_STATE, null));
        } else if (i == batch.size()) {
            batch.forEach(Binding::publish);
            result.complete(null);
        } else {
            Binding binding = batch.get(i);
            binding.listen().addListener(f -> {
                if (!f.isSuccess() || binding.closing) {
                    batch.forEach(Binding::close);
                    result.completeExceptionally(new Failure(Wire.Error.BIND_FAILED, binding.mapping.id));
                } else {
                    bindNext(owner, batch, i + 1, result);
                }
            });
        }
    }

    public void remove(Session owner, boolean drain) {
        for (Binding binding : List.copyOf(reserved.values())) {
            if (binding.owner == owner) binding.close(drain);
        }
    }

    private final class Binding {
        final Session owner;
        final Mapping mapping;
        final String key;
        final Set<Flow> visitors = new HashSet<>();
        final Map<InetSocketAddress, Flow> udpVisitors = new HashMap<>();
        Channel listener;
        boolean published, closing;

        Binding(Session owner, Mapping mapping) {
            this.owner = owner;
            this.mapping = mapping;
            key = mapping.protocol + ":" + mapping.remotePort;
        }

        ChannelFuture listen() {
            InetSocketAddress addr = new InetSocketAddress(address, mapping.remotePort);
            ChannelFuture bind;
            if (mapping.udp()) {
                bind = new Bootstrap().group(transport.group).channelFactory(UdpSocket::open)
                        .option(ChannelOption.AUTO_READ, false)
                        .handler(new SimpleChannelInboundHandler<DatagramPacket>() {
                            @Override protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) {
                                if (!published || owner.closed || owner.draining) return;
                                InetSocketAddress sender = packet.sender();
                                Flow existing = udpVisitors.get(sender);
                                if (existing != null) existing.sendDatagram(packet.content().retain());
                                else visitor(ctx.channel(), sender, packet);
                            }
                        }).bind(addr);
            } else {
                bind = new ServerBootstrap().group(transport.group).channel(NioServerSocketChannel.class)
                        .option(ChannelOption.AUTO_READ, false)
                        .childOption(ChannelOption.AUTO_READ, false)
                        .childOption(ChannelOption.ALLOW_HALF_CLOSURE, true)
                        .childOption(ChannelOption.TCP_NODELAY, true)
                        .childOption(ChannelOption.SO_SNDBUF, 4 * Transport.CHUNK)
                        .childOption(ChannelOption.SO_RCVBUF, 4 * Transport.CHUNK)
                        .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, Transport.WATERMARK)
                        .childOption(ChannelOption.RCVBUF_ALLOCATOR, new FixedRecvByteBufAllocator(Transport.CHUNK).maxMessagesPerRead(1))
                        .childHandler(new ChannelInitializer<Channel>() {
                            @Override protected void initChannel(Channel ch) {
                                ch.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                                    @Override public void channelActive(ChannelHandlerContext ctx) {
                                        visitor(ch, null, null);
                                        ctx.fireChannelActive();
                                    }
                                });
                            }
                        }).bind(addr);
            }
            listener = bind.channel();
            return bind;
        }

        void publish() {
            published = true;
            owner.metrics.add("bindings", 1);
            listener.config().setAutoRead(true);
        }

        void visitor(Channel socket, InetSocketAddress sender, DatagramPacket first) {
            Flow flow = new Flow(owner, mapping, true);
            if (!published || !owner.admit(flow)) {
                if (sender == null) socket.close();
                else owner.metrics.count("udp.drop.capacity");
                return;
            }
            flow.local = socket;
            flow.visitor = sender;
            visitors.add(flow);
            if (sender != null) {
                udpVisitors.put(sender, flow);
                flow.saveFirst(first.content().retain());
            } else {
                socket.closeFuture().addListener(f -> {
                    if (!flow.ready) flow.finish("visitor_closed", true);
                });
            }
            flow.start(() -> {
                visitors.remove(flow);
                if (sender != null) udpVisitors.remove(sender, flow);
            });
            owner.connection.createStream(QuicStreamType.BIDIRECTIONAL, new ChannelInitializer<QuicStreamChannel>() {
                @Override protected void initChannel(QuicStreamChannel stream) {
                    Transport.streamOptions(stream, true);
                    flow.attach(stream);
                    if (flow.stream == null) return;
                    flow.readHandshake(frame -> {
                        if (frame.type == Wire.Type.OPEN_OK) flow.accept();
                        else if (frame.type == Wire.Type.OPEN_ERR) {
                            owner.metrics.count("peer.open.error." + frame.string("code"));
                            flow.finish("peer_open_error", false);
                        } else flow.finish("open_protocol", true);
                    });
                }
            }).addListener(result -> {
                if (!result.isSuccess()) flow.finish("stream_limit", true);
                else if (!flow.closed) flow.sendOpen();
            });
        }

        void close() { close(false); }

        void close(boolean drain) {
            if (!closing) {
                closing = true;
                if (published) {
                    published = false;
                    owner.metrics.add("bindings", -1);
                }
                if (listener == null) reserved.remove(key, this);
                else listener.close().addListener(f -> reserved.remove(key, this));
            }
            for (Flow flow : List.copyOf(visitors)) {
                if (!drain || flow.udp || !flow.ready) flow.finish("binding_closed", true);
            }
        }
    }
}

