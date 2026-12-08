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
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import tunnel.quic.bootstrap.Runtime;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.MappingSpec;
import tunnel.quic.server.forward.TcpVisitor;
import tunnel.quic.server.forward.UdpAssociation;
import tunnel.quic.server.session.ServerSession;
import tunnel.quic.transport.quic.QuicChannelAdapter;
import tunnel.quic.transport.quic.UdpSocket;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** 一个已授权端口的监听器和访客路由。published 之前不向转发层暴露。R03 */
public final class PortBinding {
    private final BindingRegistry registry;
    private final ServerSession owner;
    private final MappingSpec spec;
    private final InetAddress address;
    private final Runtime runtime;
    private final Settings.Limits limits;
    private final String key;
    private final Set<TcpVisitor> visitors = new HashSet<>();
    private final Map<InetSocketAddress, UdpAssociation> udpVisitors = new HashMap<>();
    private Channel listener;
    private boolean published;
    private boolean closing;

    PortBinding(BindingRegistry registry, ServerSession owner, MappingSpec spec,
                InetAddress address, Runtime runtime, Settings.Limits limits) {
        this.registry = registry;
        this.owner = owner;
        this.spec = spec;
        this.address = address;
        this.runtime = runtime;
        this.limits = limits;
        this.key = spec.protocol + ":" + spec.remotePort;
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

    public boolean published() {
        return published;
    }

    public boolean closing() {
        return closing;
    }

    public Channel listener() {
        return listener;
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
                            if (!published || owner.closed() || owner.draining()) return;
                            InetSocketAddress sender = packet.sender();
                            UdpAssociation existing = udpVisitors.get(sender);
                            if (existing != null) {
                                existing.offer(packet.content().retain());
                            } else {
                                UdpAssociation association = new UdpAssociation(owner, PortBinding.this, sender);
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
                    .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, QuicChannelAdapter.waterMark(chunk))
                    .childOption(ChannelOption.RCVBUF_ALLOCATOR,
                            new FixedRecvByteBufAllocator(chunk).maxMessagesPerRead(1))
                    .childHandler(new ChannelInitializer<Channel>() {
                        @Override
                        protected void initChannel(Channel channel) {
                            channel.pipeline().addLast(new ChannelInboundHandlerAdapter() {
                                @Override
                                public void channelActive(ChannelHandlerContext context) {
                                    if (!published || owner.closed() || owner.draining()) {
                                        channel.close();
                                        return;
                                    }
                                    TcpVisitor visitor = new TcpVisitor(owner, PortBinding.this, channel);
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
        if (closing) return;
        published = true;
        owner.metrics().add("bindings", 1);
        listener.config().setAutoRead(true);
    }

    public void close(boolean drain) {
        if (closing) return;
        closing = true;
        if (published) {
            published = false;
            owner.metrics().add("bindings", -1);
        }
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

    public UdpAssociation udp(InetSocketAddress visitor) {
        return udpVisitors.get(visitor);
    }
}
