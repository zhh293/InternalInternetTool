package tunnel.quic.server.binding;

import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.FixedRecvByteBufAllocator;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.core.Metrics;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.protocol.MappingSpec;
import tunnel.quic.server.forward.TcpVisitor;
import tunnel.quic.server.forward.UdpAssociation;
import tunnel.quic.server.session.ServerSession;
import tunnel.quic.transport.quic.UdpSocket;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 一个已授权端口的唯一监听器，以及共享它的成员会话集合。published 之前不向
 * 转发层暴露；访客按轮询选择成员会话，由该会话建流。R03/R09
 */
public final class PortBinding {
    private final BindingRegistry registry;
    private final ServerSession owner;
    private final MappingSpec spec;
    private final InetAddress address;
    private final Runtime runtime;
    private final Settings.Limits limits;
    private final Metrics metrics;
    private final String key;
    private final String clientId;
    private final CopyOnWriteArrayList<ServerSession> members = new CopyOnWriteArrayList<>();
    private final AtomicInteger cursor = new AtomicInteger();
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final Set<TcpVisitor> visitors = ConcurrentHashMap.newKeySet();
    private final Map<InetSocketAddress, UdpAssociation> udpVisitors = new ConcurrentHashMap<>();
    private volatile Channel listener;
    private volatile boolean published;
    private volatile boolean closing;

    PortBinding(BindingRegistry registry, ServerSession owner, MappingSpec spec,
                InetAddress address, Runtime runtime, Settings.Limits limits) {
        this.registry = registry;
        this.owner = owner;
        this.spec = spec;
        this.address = address;
        this.runtime = runtime;
        this.limits = limits;
        this.metrics = runtime.metrics;
        this.key = spec.protocol + ":" + spec.remotePort;
        this.clientId = owner.clientId();
    }

    public String key() {
        return key;
    }

    public MappingSpec spec() {
        return spec;
    }

    public ServerSession owner() {
        return owner;
    }

    public String clientId() {
        return clientId;
    }

    public boolean published() {
        return published;
    }

    public boolean closing() {
        return closing;
    }

    public Channel listener() {
        return listener;
    }

    /** 发布（或发布失败）后完成，供同 clientId 的其他连接等待注册结果。R09 */
    public CompletableFuture<Void> ready() {
        return ready;
    }

    public void join(ServerSession session) {
        members.addIfAbsent(session);
    }

    public boolean hasMember(ServerSession session) {
        return members.contains(session);
    }

    /** 轮询选择一个未关闭、未排空且仍有对应协议名额的成员。R09 */
    public ServerSession select(boolean udp) {
        ServerSession[] snapshot = members.toArray(new ServerSession[0]);
        int size = snapshot.length;
        if (size == 0) return null;
        int start = Math.floorMod(cursor.getAndIncrement(), size);
        for (int i = 0; i < size; i++) {
            ServerSession candidate = snapshot[(start + i) % size];
            if (candidate.usable(udp)) return candidate;
        }
        return null;
    }

    public ChannelFuture listen() {
        InetSocketAddress endpoint = new InetSocketAddress(address, spec.remotePort);
        ChannelFuture bind;
        if (spec.udp()) {
            bind = new Bootstrap()
                    .group(runtime.group)
                    .channelFactory(UdpSocket::open)
                    .option(ChannelOption.AUTO_READ, false)
                    .handler(new SimpleChannelInboundHandler<DatagramPacket>() {
                        @Override
                        protected void channelRead0(ChannelHandlerContext context, DatagramPacket packet) {
                            if (!published || closing) return;
                            InetSocketAddress sender = packet.sender();
                            UdpAssociation existing = udpVisitors.get(sender);
                            if (existing != null) {
                                existing.offer(packet.content().retain());
                            } else {
                                ServerSession session = select(true);
                                if (session == null) {
                                    metrics.count("udp.drop.capacity");
                                    return;
                                }
                                UdpAssociation association = new UdpAssociation(session, PortBinding.this, sender);
                                udpVisitors.put(sender, association);
                                association.start(packet.content().retain());
                            }
                        }
                    })
                    .bind(endpoint);
        } else {
            int chunk = limits.tcpChunk;
            bind = new ServerBootstrap()
                    .group(runtime.group)
                    .channel(NioServerSocketChannel.class)
                    .option(ChannelOption.AUTO_READ, false)
                    .childOption(ChannelOption.AUTO_READ, false)
                    .childOption(ChannelOption.ALLOW_HALF_CLOSURE, true)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childOption(ChannelOption.SO_SNDBUF, 4 * chunk)
                    .childOption(ChannelOption.SO_RCVBUF, 4 * chunk)
                    .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK,
                            new WriteBufferWaterMark(256 * 1024, 1024 * 1024))
                    .childOption(ChannelOption.RCVBUF_ALLOCATOR,
                            new FixedRecvByteBufAllocator(chunk).maxMessagesPerRead(4))
                    .childHandler(new ChannelInitializer<Channel>() {
                        @Override
                        protected void initChannel(Channel channel) {
                            channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                                @Override
                                public void channelActive(ChannelHandlerContext context) {
                                    ServerSession session = published ? select(false) : null;
                                    if (session == null) {
                                        channel.close();
                                        return;
                                    }
                                    TcpVisitor visitor = new TcpVisitor(session, PortBinding.this, channel);
                                    visitors.add(visitor);
                                    visitor.start();
                                    context.fireChannelActive();
                                }
                            });
                        }
                    })
                    .bind(endpoint);
        }
        listener = bind.channel();
        return bind;
    }

    public void publish() {
        if (closing || published) return;
        published = true;
        metrics.add("bindings", 1);
        listener.config().setAutoRead(true);
        ready.complete(null);
    }

    /** 从成员集合移出一个会话；最后一名成员离开才关闭监听器并释放端口。R09 */
    public void leave(ServerSession session, boolean drain) {
        members.remove(session);
        if (members.isEmpty()) close(drain);
    }

    public void close(boolean drain) {
        if (closing) return;
        closing = true;
        members.clear();
        if (published) {
            published = false;
            metrics.add("bindings", -1);
        }
        ready.completeExceptionally(new BindingRegistry.Failure(ErrorCode.BAD_STATE, spec.id));
        if (listener == null) {
            registry.release(this);
        } else {
            listener.close().addListener(done -> registry.release(this));
        }
        for (TcpVisitor visitor : List.copyOf(visitors)) {
            if (!drain || !visitor.ready()) visitor.finish("binding_closed", true);
        }
        for (UdpAssociation association : List.copyOf(udpVisitors.values())) {
            association.finish("binding_closed", true);
        }
    }

    public void add(TcpVisitor visitor) {
        visitors.add(visitor);
    }

    public void remove(TcpVisitor visitor) {
        visitors.remove(visitor);
    }

    public void remove(UdpAssociation association) {
        udpVisitors.remove(association.visitor(), association);
    }

    /** 面板快照：只读计数，构造时不阻塞数据面。R10 */
    public static final class Snapshot {
        public final String key;
        public final String mappingId;
        public final String protocol;
        public final int port;
        public final String clientId;
        public final boolean published;
        public final boolean closing;
        public final int members;
        public final int visitors;
        public final int udpVisitors;

        Snapshot(String key, String mappingId, String protocol, int port, String clientId,
                 boolean published, boolean closing, int members, int visitors, int udpVisitors) {
            this.key = key;
            this.mappingId = mappingId;
            this.protocol = protocol;
            this.port = port;
            this.clientId = clientId;
            this.published = published;
            this.closing = closing;
            this.members = members;
            this.visitors = visitors;
            this.udpVisitors = udpVisitors;
        }
    }

    public Snapshot snapshot() {
        return new Snapshot(key, spec.id, spec.protocol, spec.remotePort, clientId,
                published, closing, members.size(), visitors.size(), udpVisitors.size());
    }
}
