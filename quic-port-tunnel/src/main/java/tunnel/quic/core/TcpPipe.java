package tunnel.quic.core;

import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.socket.ChannelInputShutdownEvent;
import io.netty.channel.socket.DuplexChannel;
import tunnel.quic.transport.quic.Transport;

final class TcpPipe {
    private final Flow flow;
    private final Leg local;
    private final Leg quic;

    TcpPipe(Flow flow) {
        this.flow = flow;
        local = new Leg(flow.local, flow.stream, flow.serverSide ? "upload1" : "download1");
        quic = new Leg(flow.stream, flow.local, flow.serverSide ? "download2" : "upload2");
        local.opposite = quic;
        quic.opposite = local;
    }

    void install() {
        local.source.pipeline().addLast(local);
        quic.source.pipeline().addLast(quic);
    }

    void start() {
        local.started = true;
        quic.started = true;
        local.readNext();
        quic.readNext();
    }

    private final class Leg extends SimpleChannelInboundHandler<ByteBuf> {
        final Channel source, destination;
        final String direction;
        Leg opposite;
        boolean started, reading, inputFin, outputFin, shuttingDown;
        int reserved, pending;
        long pausedAt;
        final Runnable wake = this::readNext;

        Leg(Channel source, Channel destination, String direction) {
            this.source = source;
            this.destination = destination;
            this.direction = direction;
        }

        void readNext() {
            if (!started || flow.closed || inputFin || reading) return;
            if (!destination.isActive()) {
                flow.finish("destination_closed", true);
                return;
            }
            boolean writable = pending < 4 * Transport.CHUNK && destination.isWritable();
            boolean reservedBatch = writable && flow.session.reserveTcp(direction, Transport.CHUNK);
            if (writable && !reservedBatch) flow.session.waitForTcp(wake);
            else flow.session.cancelTcpWait(wake);
            if (!reservedBatch) {
                if (pausedAt == 0) {
                    pausedAt = System.nanoTime();
                    flow.session.metrics.count("tcp.pause." + direction);
                    flow.session.metrics.add("tcp.paused." + direction, 1);
                }
                return;
            }
            clearPause();
            reserved = Transport.CHUNK;
            reading = true;
            source.read();
        }

        @Override protected void channelRead0(ChannelHandlerContext ctx, ByteBuf bytes) {
            int size = bytes.readableBytes();
            if (size == 0 || flow.closed) return;
            if (reading && size <= reserved) {
                reserved -= size;
            } else if (!started && size <= Transport.CHUNK && flow.session.reserveTcp(direction, size)) {
                // Raw bytes coalesced with OPEN_OK during the decoder handoff.
            } else {
                flow.finish("read_batch_limit", true);
                return;
            }
            pending += size;
            destination.writeAndFlush(bytes.retain()).addListener(f -> {
                pending -= size;
                flow.session.releaseTcp(direction, size);
                if (!f.isSuccess()) flow.finish("tcp_write", true);
                else {
                    propagateFin();
                    readNext();
                }
            });
        }

        @Override public void channelReadComplete(ChannelHandlerContext ctx) {
            returnUnused();
            readNext();
        }

        @Override public void channelWritabilityChanged(ChannelHandlerContext ctx) {
            opposite.readNext();
            ctx.fireChannelWritabilityChanged();
        }

        @Override public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
            if (event == ChannelInputShutdownEvent.INSTANCE) {
                inputFin = true;
                flow.session.cancelTcpWait(wake);
                clearPause();
                returnUnused();
                flow.startFinDeadline();
                propagateFin();
            } else ctx.fireUserEventTriggered(event);
        }

        void propagateFin() {
            if (flow.closed || !inputFin || pending != 0 || shuttingDown) return;
            shuttingDown = true;
            ((DuplexChannel) destination).shutdownOutput().addListener(f -> {
                if (!f.isSuccess()) {
                    flow.finish("fin_write", true);
                    return;
                }
                outputFin = true;
                closeWhenDrained();
            });
        }

        void closeWhenDrained() {
            if (outputFin && opposite.outputFin) flow.finish("tcp_fin", false);
        }

        void returnUnused() {
            if (!reading) return;
            reading = false;
            flow.session.releaseTcp(direction, reserved);
            reserved = 0;
        }

        void clearPause() {
            if (pausedAt == 0) return;
            flow.session.metrics.add("tcp.pause.nanos." + direction, System.nanoTime() - pausedAt);
            flow.session.metrics.add("tcp.paused." + direction, -1);
            pausedAt = 0;
        }

        @Override public void channelInactive(ChannelHandlerContext ctx) {
            flow.session.cancelTcpWait(wake);
            returnUnused();
            clearPause();
            if (shuttingDown && opposite.shuttingDown) closeWhenDrained();
            else flow.finish("tcp_closed", true);
            ctx.fireChannelInactive();
        }

        @Override public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            flow.finish("tcp_error", true);
        }
    }
}

