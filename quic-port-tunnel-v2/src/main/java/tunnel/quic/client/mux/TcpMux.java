package tunnel.quic.client.mux;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOption;
import io.netty.channel.ConnectTimeoutException;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.FixedRecvByteBufAllocator;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.channel.socket.DuplexChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.transport.TunnelChannel;

import java.util.concurrent.RejectedExecutionException;

/**
 * TCP 访客在客户端的映射：本地 TCP ⇄ QUIC 双向流。
 * 下载方向为本地→流，上传方向为流→本地。R04/R05
 */
public final class TcpMux extends Mux {
    private Leg download;
    private Leg upload;

    TcpMux(MuxPool pool, Settings.Mapping mapping, TunnelChannel stream,
           Codec.Decoder decoder, ChannelHandler handshake) {
        super(pool, mapping, stream, decoder, handshake);
    }

    @Override
    public void start() {
        try {
            session.runtime().submit(() -> {
                int chunk = session.limits().tcpChunk;
                Bootstrap bootstrap = new Bootstrap()
                        .group(session.loop())
                        .channel(NioSocketChannel.class)
                        .option(ChannelOption.AUTO_READ, false)
                        .option(ChannelOption.ALLOW_HALF_CLOSURE, true)
                        .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, session.limits().openMillis)
                        .option(ChannelOption.TCP_NODELAY, true)
                        .option(ChannelOption.SO_SNDBUF, 4 * chunk)
                        .option(ChannelOption.SO_RCVBUF, 4 * chunk)
                        .option(ChannelOption.WRITE_BUFFER_WATER_MARK,
                                new WriteBufferWaterMark(256 * 1024, 1024 * 1024))
                        .option(ChannelOption.RCVBUF_ALLOCATOR,
                                new FixedRecvByteBufAllocator(chunk).maxMessagesPerRead(1))
                        .handler(new ChannelInboundHandlerAdapter());
                session.execute(() -> connect(bootstrap));
            });
        } catch (RejectedExecutionException error) {
            reject(ErrorCode.CAPACITY);
        }
    }

    private void connect(Bootstrap bootstrap) {
        if (closed || pool.get(streamId) != this) return;
        ChannelFuture dial = bootstrap.connect(mapping.local);
        local = dial.channel();
        dial.addListener(done -> {
            if (closed || pool.get(streamId) != this) {
                dial.channel().close();
            } else if (done.isSuccess()) {
                activate(dial.channel());
            } else {
                reject(done.cause() instanceof ConnectTimeoutException
                        ? ErrorCode.CONNECT_TIMEOUT
                        : ErrorCode.CONNECT_FAILED);
            }
        });
    }

    private void activate(Channel channel) {
        if (closed || pool.get(streamId) != this) {
            channel.close();
            return;
        }
        local = channel;
        // 握手阶段由解码器自动读取；数据阶段必须交给 Leg 的手动读循环。
        stream.config().setAutoRead(false);
        download = new Leg(channel, stream, "download1");
        upload = new Leg(stream, channel, "upload2");
        download.opposite = upload;
        upload.opposite = download;
        channel.pipeline().addLast(download);
        stream.pipeline().addLast(upload);
        removeHandshake();
        openSucceeded();
        download.start();
        upload.start();
    }

    private final class Leg extends io.netty.channel.SimpleChannelInboundHandler<ByteBuf> {
        final Channel source;
        final Channel destination;
        final String direction;
        Leg opposite;
        boolean started;
        boolean reading;
        boolean inputFin;
        boolean outputFin;
        boolean shuttingDown;
        int reserved;
        int pending;
        long pausedAt;
        final Runnable wake = this::readNext;

        Leg(Channel source, Channel destination, String direction) {
            this.source = source;
            this.destination = destination;
            this.direction = direction;
        }

        void start() {
            started = true;
            readNext();
        }

        void readNext() {
            if (!source.eventLoop().inEventLoop()) {
                source.eventLoop().execute(this::readNext);
                return;
            }
            if (!started || closed || inputFin || reading) return;
            if (!destination.isActive()) {
                finish("destination_closed", true);
                return;
            }
            int batch = 4 * session.limits().tcpChunk;
            boolean writable = pending < batch && destination.isWritable();
            boolean reservedBatch = writable && pool.reserveTcp(direction, batch);
            if (writable && !reservedBatch) pool.waitForTcp(wake);
            else pool.cancelTcpWait(wake);
            if (!reservedBatch) {
                if (pausedAt == 0) {
                    pausedAt = System.nanoTime();
                    session.metrics().count("tcp.pause." + direction);
                    session.metrics().add("tcp.paused." + direction, 1);
                }
                return;
            }
            clearPause();
            reserved = batch;
            reading = true;
            source.read();
        }

        @Override
        protected void channelRead0(ChannelHandlerContext context, ByteBuf bytes) {
            int size = bytes.readableBytes();
            if (size == 0 || closed) return;
            if (reading && size <= reserved) {
                reserved -= size;
            } else if (!started && size <= session.limits().tcpChunk
                    && pool.reserveTcp(direction, size)) {
                // OPEN 握手移除解码器时同一 cumulation 里的业务字节。
            } else {
                finish("read_batch_limit", true);
                return;
            }
            session.metrics().addTotal("total.bytes", size);
            session.metrics().addTotal("total.tcp.bytes", size);
            pending += size;
            destination.write(bytes.retain()).addListener(done -> {
                pending -= size;
                pool.releaseTcp(direction, size);
                if (!done.isSuccess()) {
                    finish("tcp_write", true);
                } else {
                    propagateFin();
                    readNext();
                }
            });
        }

        @Override
        public void channelReadComplete(ChannelHandlerContext context) {
            destination.flush();
            returnUnused();
            readNext();
        }

        @Override
        public void channelWritabilityChanged(ChannelHandlerContext context) {
            if (opposite != null) opposite.readNext();
            context.fireChannelWritabilityChanged();
        }

        @Override
        public void userEventTriggered(ChannelHandlerContext context, Object event) {
            if (event == ChannelInputShutdownEvent.INSTANCE) {
                inputFin = true;
                pool.cancelTcpWait(wake);
                clearPause();
                returnUnused();
                beginFinDeadline();
                propagateFin();
            } else {
                context.fireUserEventTriggered(event);
            }
        }

        void propagateFin() {
            if (closed || !inputFin || pending != 0 || shuttingDown) return;
            shuttingDown = true;
            shutdownOutput(destination).addListener(done -> {
                if (!done.isSuccess()) {
                    finish("fin_write", true);
                } else {
                    outputFin = true;
                    closeWhenDrained();
                }
            });
        }

        void closeWhenDrained() {
            if (outputFin && opposite.outputFin) finish("tcp_fin", false);
        }

        io.netty.channel.ChannelFuture shutdownOutput(Channel channel) {
            if (channel instanceof TunnelChannel) return ((TunnelChannel) channel).shutdownOutput();
            return ((DuplexChannel) channel).shutdownOutput();
        }

        void returnUnused() {
            if (!reading) return;
            reading = false;
            pool.releaseTcp(direction, reserved);
            reserved = 0;
        }

        void clearPause() {
            if (pausedAt == 0) return;
            session.metrics().add("tcp.pause.nanos." + direction, System.nanoTime() - pausedAt);
            session.metrics().add("tcp.paused." + direction, -1);
            pausedAt = 0;
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            pool.cancelTcpWait(wake);
            returnUnused();
            clearPause();
            if (shuttingDown && opposite.shuttingDown) closeWhenDrained();
            else finish("tcp_closed", true);
            context.fireChannelInactive();
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            finish("tcp_error", true);
        }
    }
}
