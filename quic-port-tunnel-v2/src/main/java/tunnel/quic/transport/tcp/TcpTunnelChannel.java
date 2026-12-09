package tunnel.quic.transport.tcp;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelProgressivePromise;
import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.util.ReferenceCountUtil;
import tunnel.quic.transport.DelegatingChannel;

import java.nio.channels.ClosedChannelException;
import java.util.ArrayDeque;
import java.util.Queue;

/**
 * TCP/TLS 内部 Mux 流：用 EmbeddedChannel 承载与 QUIC 流相同的 Netty pipeline，
 * 出站 ByteBuf 转成 DATA 帧，入站帧按 autoRead/read() 语义回放给处理器。
 */
final class TcpTunnelChannel extends DelegatingChannel {
    private static final Object FIN = new Object();
    private static final Object CLOSE = new Object();

    private final TcpTunnelConnection connection;
    private final long streamId;
    private final EmbeddedChannel pipeline = new EmbeddedChannel();
    private final Queue<Object> inbound = new ArrayDeque<>();
    private final Outbound outbound = new Outbound();

    private volatile boolean closed;
    private volatile boolean remoteClosed;
    private boolean outputShutdown;
    private boolean readPending;
    private boolean draining;

    TcpTunnelChannel(TcpTunnelConnection connection, long streamId, int chunk) {
        this.connection = connection;
        this.streamId = streamId;
        pipeline.config()
                .setAutoRead(true)
                .setWriteBufferWaterMark(new WriteBufferWaterMark(chunk, 4 * chunk));
        pipeline.pipeline().addLast(outbound);
    }

    @Override
    protected Channel delegate() {
        return pipeline;
    }

    @Override
    public long streamId() {
        return streamId;
    }

    @Override
    public EventLoop eventLoop() {
        return connection.eventLoop();
    }

    @Override
    public boolean isOpen() {
        return !closed;
    }

    @Override
    public boolean isActive() {
        return !closed && connection.isActive();
    }

    @Override
    public boolean isWritable() {
        return !closed && !outputShutdown && connection.isWritable();
    }

    @Override
    public ChannelPromise newPromise() {
        return connection.channel().newPromise();
    }

    @Override
    public ChannelProgressivePromise newProgressivePromise() {
        return connection.channel().newProgressivePromise();
    }

    @Override
    public io.netty.channel.ChannelFuture newSucceededFuture() {
        return connection.channel().newSucceededFuture();
    }

    @Override
    public io.netty.channel.ChannelFuture newFailedFuture(Throwable cause) {
        return connection.channel().newFailedFuture(cause);
    }

    @Override
    public ChannelPromise voidPromise() {
        return connection.channel().voidPromise();
    }

    @Override
    public Channel read() {
        connection.execute(this::readInline);
        return this;
    }

    @Override
    public Channel flush() {
        connection.flush();
        return this;
    }

    @Override
    public ChannelFuture write(Object message) {
        return write(message, newPromise());
    }

    @Override
    public ChannelFuture write(Object message, ChannelPromise promise) {
        if (message instanceof ByteBuf) {
            outbound.send((ByteBuf) message, promise);
        } else {
            ReferenceCountUtil.release(message);
            promise.setFailure(new IllegalArgumentException("unsupported stream message"));
        }
        return promise;
    }

    @Override
    public ChannelFuture writeAndFlush(Object message) {
        return writeAndFlush(message, newPromise());
    }

    @Override
    public ChannelFuture writeAndFlush(Object message, ChannelPromise promise) {
        write(message, promise);
        flush();
        return promise;
    }

    @Override
    public ChannelFuture close() {
        return close(newPromise());
    }

    @Override
    public ChannelFuture close(ChannelPromise promise) {
        connection.execute(() -> localClose(promise, false));
        return promise;
    }

    @Override
    public ChannelFuture shutdownOutput() {
        ChannelPromise promise = newPromise();
        connection.execute(() -> {
            if (closed || outputShutdown) {
                promise.setSuccess();
                return;
            }
            outputShutdown = true;
            connection.writeControlFrame(TcpFrame.FIN, streamId, connection.channel().voidPromise());
            promise.setSuccess();
        });
        return promise;
    }

    @Override
    public ChannelFuture shutdown(int code) {
        ChannelPromise promise = newPromise();
        connection.execute(() -> localClose(promise, true));
        return promise;
    }

    private void readInline() {
        if (closed) return;
        readPending = true;
        drain();
    }

    /** 连接线程收到 DATA/FIN/CLOSE 后按顺序入队。 */
    void deliver(ByteBuf data) {
        if (closed) {
            data.release();
            return;
        }
        inbound.add(data);
        connection.queued(data.readableBytes());
        if (pipeline.config().isAutoRead() || readPending) drain();
    }

    void remoteFin() {
        if (closed) return;
        inbound.add(FIN);
        if (pipeline.config().isAutoRead() || readPending) drain();
    }

    void writabilityChanged() {
        if (!closed) pipeline.pipeline().fireChannelWritabilityChanged();
    }

    void remoteClose() {
        if (closed) {
            releaseInbound();
            return;
        }
        remoteClosed = true;
        closed = true;
        releaseInbound();
        connection.streamClosed(this);
        pipeline.close();
    }

    private void localClose(ChannelPromise promise, boolean reset) {
        if (closed) {
            promise.setSuccess();
            return;
        }
        closed = true;
        releaseInbound();
        connection.streamClosed(this);
        if (!remoteClosed && connection.isActive()) {
            connection.writeControlFrame(TcpFrame.CLOSE, streamId, connection.channel().voidPromise());
        }
        pipeline.close();
        promise.setSuccess();
    }

    private void drain() {
        if (closed || draining) return;
        draining = true;
        try {
            int delivered = 0;
            for (;;) {
                boolean auto = pipeline.config().isAutoRead();
                if (!auto && !readPending) break;
                Object next = inbound.poll();
                if (next == null) {
                    if (!auto) readPending = true;
                    break;
                }
                readPending = false;
                if (next instanceof ByteBuf) {
                    connection.queued(-((ByteBuf) next).readableBytes());
                    pipeline.pipeline().fireChannelRead(next);
                    ++delivered;
                } else if (next == FIN) {
                    pipeline.pipeline().fireUserEventTriggered(ChannelInputShutdownEvent.INSTANCE);
                } else {
                    remoteClose();
                    break;
                }
                if (!auto) break;
            }
            if (delivered > 0) pipeline.pipeline().fireChannelReadComplete();
        } finally {
            draining = false;
        }
        if (!closed && readPending && !inbound.isEmpty()) drain();
    }

    private void releaseInbound() {
        for (;;) {
            Object next = inbound.poll();
            if (next == null) return;
            if (next instanceof ByteBuf) {
                connection.queued(-((ByteBuf) next).readableBytes());
                ((ByteBuf) next).release();
            }
        }
    }

    private final class Outbound extends ChannelOutboundHandlerAdapter {
        @Override
        public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
            if (!(message instanceof ByteBuf)) {
                ReferenceCountUtil.release(message);
                promise.setFailure(new IllegalArgumentException("unsupported stream message"));
                return;
            }
            send((ByteBuf) message, promise);
        }

        void send(ByteBuf message, ChannelPromise promise) {
            if (closed || outputShutdown) {
                message.release();
                promise.setFailure(new ClosedChannelException());
                return;
            }
            connection.writeData(streamId, message, promise);
        }
    }
}
