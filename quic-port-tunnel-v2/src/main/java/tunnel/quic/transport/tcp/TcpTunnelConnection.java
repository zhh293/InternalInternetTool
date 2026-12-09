package tunnel.quic.transport.tcp;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.util.ReferenceCountUtil;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.TunnelChannel;
import tunnel.quic.transport.TunnelConnection;

import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * 一条 TCP/TLS 长连接的逻辑连接：内部 9 字节帧 Mux 提供与 QUIC 相同的
 * openStream / streamHandler / datagramHandler 能力。客户端流号为 0,4,8…，
 * 服务端为 1,5,9…，两方向不会碰撞。
 */
final class TcpTunnelConnection extends ChannelInboundHandlerAdapter implements TunnelConnection {
    private final Channel channel;
    private final Settings.Limits limits;
    private final String role;
    private final long step;
    private final Map<Long, TcpTunnelChannel> streams = new ConcurrentHashMap<>();
    private final Object streamLock = new Object();
    private final List<TunnelChannel> pendingStreams = new ArrayList<>();
    private final int datagramLimit;

    private Consumer<TunnelChannel> streamHandler;
    private BiConsumer<Long, ByteBuf> datagramHandler;
    private Consumer<Throwable> closeHandler;
    private long nextStreamId;
    private long queuedBytes;
    private boolean readPaused;
    private boolean flushScheduled;
    private volatile boolean closed;
    private boolean notified;

    TcpTunnelConnection(Channel channel, Settings.Limits limits, String role) {
        this.channel = channel;
        this.limits = limits;
        this.role = role;
        boolean client = "client".equals(role);
        this.nextStreamId = client ? 0 : 1;
        this.step = client ? 4 : 4;
        this.datagramLimit = limits.datagram ? limits.maxDatagram : 0;
    }

    Channel channel() {
        return channel;
    }

    @Override
    public EventLoop eventLoop() {
        return channel.eventLoop();
    }

    @Override
    public boolean isActive() {
        return !closed && channel.isActive();
    }

    @Override
    public int datagramLimit() {
        return datagramLimit;
    }

    boolean isWritable() {
        return !closed && channel.isActive() && channel.isWritable();
    }

    @Override
    public CompletionStage<TunnelChannel> openStream() {
        CompletableFuture<TunnelChannel> opened = new CompletableFuture<>();
        execute(() -> {
            if (closed || !channel.isActive()) {
                opened.completeExceptionally(new ClosedChannelException());
                return;
            }
            long streamId = allocate();
            if (streamId < 0) {
                opened.completeExceptionally(new IllegalStateException("stream id exhausted"));
                return;
            }
            TcpTunnelChannel stream = new TcpTunnelChannel(this, streamId, limits.tcpChunk);
            streams.put(streamId, stream);
            writeControlFrame(TcpFrame.OPEN, streamId, channel.newPromise()).addListener(done -> {
                if (done.isSuccess()) {
                    opened.complete(stream);
                } else {
                    streams.remove(streamId, stream);
                    stream.remoteClose();
                    opened.completeExceptionally(done.cause());
                }
            });
        });
        return opened;
    }

    private synchronized long allocate() {
        long id = nextStreamId;
        if (id > Integer.MAX_VALUE - step) return -1;
        nextStreamId = id + step;
        return id;
    }

    @Override
    public void streamHandler(Consumer<TunnelChannel> handler) {
        List<TunnelChannel> queued;
        synchronized (streamLock) {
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
        int size = payload.readableBytes() + 8;
        if (datagramLimit <= 0 || size > datagramLimit) return SendResult.OVERSIZE;
        if (!channel.eventLoop().inEventLoop()) {
            ByteBuf copy = payload.retainedDuplicate();
            execute(() -> {
                try {
                    sendDatagramNow(streamId, copy);
                } finally {
                    copy.release();
                }
            });
            return SendResult.ACCEPTED;
        }
        return sendDatagramNow(streamId, payload);
    }

    private SendResult sendDatagramNow(long streamId, ByteBuf payload) {
        if (closed || !channel.isActive()) return SendResult.CLOSED;
        if (!channel.isWritable()) return SendResult.FULL;
        ByteBuf data = payload.retainedSlice();
        channel.writeAndFlush(Unpooled.wrappedBuffer(
                header(streamId, TcpFrame.DATAGRAM, data.readableBytes()), data), channel.voidPromise());
        return SendResult.ACCEPTED;
    }

    void writeData(long streamId, ByteBuf payload, ChannelPromise promise) {
        execute(() -> {
            if (closed || !channel.isActive()) {
                payload.release();
                promise.setFailure(new ClosedChannelException());
                return;
            }
            ChannelPromise target = channel.newPromise();
            target.addListener(done -> {
                if (done.isSuccess()) promise.trySuccess();
                else promise.tryFailure(done.cause());
            });
            // 头和数据合成一次写，让 TLS 在同一记录里编码，减少写调用和 promise。
            channel.write(Unpooled.wrappedBuffer(
                    header(streamId, TcpFrame.DATA, payload.readableBytes()), payload), target);
        });
    }

    io.netty.channel.ChannelFuture writeControlFrame(int type, long streamId, ChannelPromise promise) {
        execute(() -> {
            if (closed || !channel.isActive()) {
                promise.setFailure(new ClosedChannelException());
                return;
            }
            channel.writeAndFlush(header(streamId, type, 0), promise);
        });
        return promise;
    }

    private ByteBuf header(long streamId, int type, int length) {
        if (streamId < 0 || streamId > Integer.MAX_VALUE) throw new IllegalArgumentException("invalid stream id");
        return channel.alloc().ioBuffer(TcpFrame.HEADER, TcpFrame.HEADER)
                .writeInt((int) streamId)
                .writeByte(type)
                .writeInt(length);
    }

    void flush() {
        if (closed) return;
        if (channel.eventLoop().inEventLoop()) scheduleFlush();
        else execute(this::scheduleFlush);
    }

    /** 同一 EventLoop 轮次内合并所有流的 flush，避免每个流各产生一次 TLS 记录。 */
    private void scheduleFlush() {
        if (flushScheduled || closed || !channel.isActive()) return;
        flushScheduled = true;
        try {
            channel.eventLoop().execute(() -> {
                flushScheduled = false;
                if (!closed && channel.isActive()) channel.flush();
            });
        } catch (RejectedExecutionException error) {
            flushScheduled = false;
        }
    }

    void streamClosed(TcpTunnelChannel stream) {
        streams.remove(stream.streamId(), stream);
    }

    /** 流内排队字节超过会话预算时停止读 TCP，把背压传回对端。 */
    void queued(long delta) {
        queuedBytes += delta;
        if (!readPaused && queuedBytes > limits.tcpBudget) {
            readPaused = true;
            channel.config().setAutoRead(false);
        } else if (readPaused && queuedBytes < limits.tcpBudget / 2) {
            readPaused = false;
            channel.config().setAutoRead(true);
        }
    }

    void execute(Runnable task) {
        if (channel.eventLoop().inEventLoop()) {
            task.run();
            return;
        }
        try {
            channel.eventLoop().execute(task);
        } catch (RejectedExecutionException error) {
            task.run();
        }
    }

    @Override
    public void channelRead(ChannelHandlerContext context, Object message) {
        if (!(message instanceof TcpFrame)) {
            ReferenceCountUtil.release(message);
            return;
        }
        TcpFrame frame = (TcpFrame) message;
        try {
            switch (frame.type) {
                case TcpFrame.OPEN:
                    onOpen(frame.streamId);
                    break;
                case TcpFrame.DATA:
                    TcpTunnelChannel data = streams.get(frame.streamId);
                    if (data != null) {
                        ByteBuf payload = frame.payload;
                        frame.payload = null;
                        data.deliver(payload);
                    }
                    break;
                case TcpFrame.FIN:
                    TcpTunnelChannel input = streams.get(frame.streamId);
                    if (input != null) input.remoteFin();
                    break;
                case TcpFrame.CLOSE:
                    TcpTunnelChannel closing = streams.get(frame.streamId);
                    if (closing != null) closing.remoteClose();
                    break;
                case TcpFrame.DATAGRAM:
                    BiConsumer<Long, ByteBuf> handler = datagramHandler;
                    if (handler != null) {
                        ByteBuf payload = frame.payload;
                        frame.payload = null;
                        handler.accept(frame.streamId, payload);
                    }
                    break;
                default:
                    break;
            }
        } finally {
            frame.release();
        }
    }

    private void onOpen(long streamId) {
        if (closed) return;
        TcpTunnelChannel stream = new TcpTunnelChannel(this, streamId, limits.tcpChunk);
        if (streams.putIfAbsent(streamId, stream) != null) {
            stream.remoteClose();
            return;
        }
        Consumer<TunnelChannel> handler;
        synchronized (streamLock) {
            handler = streamHandler;
            if (handler == null) pendingStreams.add(stream);
        }
        if (handler != null) handler.accept(stream);
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext context) {
        // 逻辑流没有独立出站缓冲，可写性由底层 TLS 连接决定；必须把变化
        // 转发给每条流，否则 Mux 的读循环会停在“等可写事件”上。
        for (TcpTunnelChannel stream : streams.values()) stream.writabilityChanged();
        context.fireChannelWritabilityChanged();
    }

    @Override
    public void channelInactive(ChannelHandlerContext context) {
        closed = true;
        for (TcpTunnelChannel stream : streams.values()) stream.remoteClose();
        streams.clear();
        notifyClose(null);
        context.fireChannelInactive();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
        notifyClose(cause);
        context.close();
    }

    private void notifyClose(Throwable cause) {
        Consumer<Throwable> handler = closeHandler;
        if (handler != null && !notified) {
            notified = true;
            handler.accept(cause);
        }
    }

    @Override
    public void close() {
        closed = true;
        channel.close();
    }

    @Override
    public String toString() {
        return "TcpTunnelConnection[" + role + "," + channel.remoteAddress() + "]";
    }
}
