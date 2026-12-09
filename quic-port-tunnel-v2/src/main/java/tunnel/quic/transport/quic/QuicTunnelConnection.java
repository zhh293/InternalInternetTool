package tunnel.quic.transport.quic;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoop;
import io.netty.handler.codec.quic.QuicChannel;
import io.netty.handler.codec.quic.QuicConnectionPathStats;
import io.netty.handler.codec.quic.QuicDatagramExtensionEvent;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.handler.codec.quic.QuicStreamType;
import io.netty.util.ReferenceCountUtil;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.DatagramHeader;
import tunnel.quic.transport.TunnelChannel;
import tunnel.quic.transport.TunnelConnection;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/** QuicChannel 的 TunnelConnection 适配器：控制流、子流和数据报都走同一条 QUIC 连接。 */
public final class QuicTunnelConnection extends ChannelInboundHandlerAdapter implements TunnelConnection {
    private final QuicChannel connection;
    private final Settings.Limits limits;
    private final String role;
    private final List<TunnelChannel> pendingStreams = new ArrayList<>();
    private Consumer<TunnelChannel> streamHandler;
    private BiConsumer<Long, ByteBuf> datagramHandler;
    private Consumer<Throwable> closeHandler;
    private volatile int datagramLimit;
    private volatile boolean closed;
    private boolean notified;

    public QuicTunnelConnection(QuicChannel connection, Settings.Limits limits, String role) {
        this.connection = connection;
        this.limits = limits;
        this.role = role;
        this.datagramLimit = initialDatagramLimit(connection, limits);
        connection.pipeline().addLast(this);
    }

    /**
     * 客户端在 connect future 完成后才创建适配器，可能已错过 DATAGRAM 扩展事件；
     * 此时用对端 transport parameters 判断能力。服务端仍在握手前安装，事件会覆盖。
     */
    private static int initialDatagramLimit(QuicChannel connection, Settings.Limits limits) {
        if (!limits.datagram) return 0;
        try {
            long peer = connection.peerTransportParameters().maxDatagramFrameSize();
            return peer > 0 ? limits.maxDatagram : 0;
        } catch (RuntimeException error) {
            return 0;
        }
    }

    @Override
    public EventLoop eventLoop() {
        return connection.eventLoop();
    }

    @Override
    public boolean isActive() {
        return !closed && connection.isActive();
    }

    @Override
    public int datagramLimit() {
        return datagramLimit;
    }

    @Override
    public CompletionStage<TunnelChannel> openStream() {
        CompletableFuture<TunnelChannel> opened = new CompletableFuture<>();
        if (closed) {
            opened.completeExceptionally(new IllegalStateException("connection closed"));
            return opened;
        }
        io.netty.util.concurrent.Future<QuicStreamChannel> future = connection.createStream(
                QuicStreamType.BIDIRECTIONAL,
                new ChannelInitializer<QuicStreamChannel>() {
                    @Override
                    protected void initChannel(QuicStreamChannel stream) {
                        try {
                            opened.complete(new QuicTunnelChannel(stream, limits));
                        } catch (RuntimeException error) {
                            opened.completeExceptionally(error);
                        }
                    }
                });
        future.addListener(done -> {
            if (!done.isSuccess()) opened.completeExceptionally(done.cause());
        });
        return opened;
    }

    @Override
    public void streamHandler(Consumer<TunnelChannel> handler) {
        List<TunnelChannel> queued;
        synchronized (pendingStreams) {
            streamHandler = handler;
            if (handler == null) return;
            queued = new ArrayList<>(pendingStreams);
            pendingStreams.clear();
        }
        for (TunnelChannel stream : queued) handler.accept(stream);
    }

    @Override
    public void datagramHandler(BiConsumer<Long, ByteBuf> handler) {
        datagramHandler = handler;
    }

    @Override
    public void closeHandler(Consumer<Throwable> handler) {
        closeHandler = handler;
    }

    @Override
    public SendResult sendDatagram(long streamId, ByteBuf payload) {
        if (!connection.eventLoop().inEventLoop()) {
            ByteBuf copy = payload.retainedDuplicate();
            connection.eventLoop().execute(() -> {
                try {
                    if (!closed) {
                        DatagramSender.send(connection, streamId, copy, datagramLimit);
                    }
                } finally {
                    copy.release();
                }
            });
            return SendResult.ACCEPTED;
        }
        if (closed || !connection.isActive()) return SendResult.CLOSED;
        DatagramSender.Result result = DatagramSender.send(connection, streamId, payload, datagramLimit);
        switch (result) {
            case ACCEPTED:
                return SendResult.ACCEPTED;
            case FULL:
                return SendResult.FULL;
            case OVERSIZE:
                return SendResult.OVERSIZE;
            case CLOSED:
                return SendResult.CLOSED;
            default:
                return SendResult.FAILED;
        }
    }

    @Override
    public void pathStats() {
        long interval = Long.getLong("tunnel.pathstats.ms", 0L);
        if (interval <= 0 || closed) return;
        connection.collectPathStats(0).addListener(done -> {
            if (done.isSuccess()) {
                QuicConnectionPathStats stats = (QuicConnectionPathStats) done.getNow();
                System.out.println("pathstats role=" + role + " rtt=" + stats.rtt()
                        + " cwnd=" + stats.cwnd() + " delivery=" + stats.deliveryRate()
                        + " sent=" + stats.sent() + " recv=" + stats.recv()
                        + " lost=" + stats.lost() + " retrans=" + stats.retrans()
                        + " pmtu=" + stats.pmtu());
            }
            if (!closed) connection.eventLoop().schedule(this::pathStats, interval, TimeUnit.MILLISECONDS);
        });
    }

    public void onStream(QuicStreamChannel stream) {
        if (closed || !QuicChannelAdapter.isBidirectional(stream)) {
            stream.shutdown(1).addListener(ignored -> stream.close());
            return;
        }
        QuicTunnelChannel channel = new QuicTunnelChannel(stream, limits);
        Consumer<TunnelChannel> handler;
        synchronized (pendingStreams) {
            handler = streamHandler;
            if (handler == null) pendingStreams.add(channel);
        }
        if (handler != null) handler.accept(channel);
    }

    @Override
    public void channelRead(ChannelHandlerContext context, Object message) {
        if (!(message instanceof ByteBuf)) {
            // QuicStreamChannel 的 inbound 事件必须继续传播给 Netty 的 streamHandler。
            context.fireChannelRead(message);
            return;
        }
        if (closed) {
            ReferenceCountUtil.release(message);
            return;
        }
        ByteBuf packet = (ByteBuf) message;
        try {
            if (packet.readableBytes() < DatagramHeader.LENGTH) return;
            long streamId = packet.readLong();
            BiConsumer<Long, ByteBuf> handler = datagramHandler;
            if (handler != null) handler.accept(streamId, packet.retainedSlice());
        } finally {
            packet.release();
        }
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext context, Object event) {
        if (event instanceof QuicDatagramExtensionEvent) {
            datagramLimit = ((QuicDatagramExtensionEvent) event).maxLength();
        }
        context.fireUserEventTriggered(event);
    }

    @Override
    public void channelInactive(ChannelHandlerContext context) {
        closed = true;
        List<TunnelChannel> queued;
        synchronized (pendingStreams) {
            queued = new ArrayList<>(pendingStreams);
            pendingStreams.clear();
        }
        for (TunnelChannel stream : queued) stream.shutdown(1).addListener(ignored -> stream.close());
        Consumer<Throwable> handler = closeHandler;
        if (handler != null && !notified) {
            notified = true;
            handler.accept(null);
        }
        context.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
        Consumer<Throwable> handler = closeHandler;
        if (handler != null && !notified) {
            notified = true;
            handler.accept(cause);
        }
        context.close();
    }

    @Override
    public void close() {
        closed = true;
        connection.close();
    }
}
