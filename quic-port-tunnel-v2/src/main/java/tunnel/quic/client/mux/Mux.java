package tunnel.quic.client.mux;

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.handler.codec.quic.QuicStreamChannel;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.client.session.ClientSession;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.ErrorCode;
import tunnel.quic.protocol.OpenResult;

/**
 * 一条访客流在客户端的轻量 MUX。首版每条流创建一个实例，结束即释放。R04/R06
 */
public abstract class Mux {
    protected final MuxPool pool;
    protected final ClientSession session;
    protected final Settings.Mapping mapping;
    protected final long streamId;
    protected final QuicStreamChannel stream;
    protected Channel local;
    protected boolean ready;
    protected boolean closed;
    private boolean rejecting;
    private final Codec.Decoder decoder;
    private final ChannelHandler handshake;
    private Timeout openTimer;
    private Timeout finTimer;
    int udpPackets;
    int udpBytes;

    Mux(MuxPool pool, Settings.Mapping mapping, QuicStreamChannel stream,
        Codec.Decoder decoder, ChannelHandler handshake) {
        this.pool = pool;
        this.session = pool.session();
        this.mapping = mapping;
        this.streamId = stream.streamId();
        this.stream = stream;
        this.decoder = decoder;
        this.handshake = handshake;
    }

    public final long streamId() {
        return streamId;
    }

    public final boolean udp() {
        return mapping.udp();
    }

    public final boolean ready() {
        return ready;
    }

    public final boolean closed() {
        return closed;
    }

    final void begin() {
        openTimer = session.runtime().after(session.limits().openMillis, () -> reject(ErrorCode.CONNECT_TIMEOUT));
    }

    /** 创建本地通道并连到目标；成功后在 EventLoop 上调用 {@link #openSucceeded()}. */
    public abstract void start();

    protected final void openSucceeded() {
        if (closed) return;
        pool.cancel(openTimer);
        openTimer = null;
        ready = true;
        pool.activated(this);
        session.metrics().count("flow.ready." + mapping.protocol());
        trace("ready");
        Codec.sendOpenResult(stream, OpenResult.ok()).addListener(done -> {
            if (!done.isSuccess()) finish("open_ack_write", true);
        });
    }

    protected final void reject(ErrorCode error) {
        if (closed || rejecting) return;
        rejecting = true;
        pool.cancel(openTimer);
        openTimer = null;
        session.metrics().count("open.error." + error);
        Codec.sendOpenResult(stream, OpenResult.error(error)).addListener(written -> {
            if (!written.isSuccess()) {
                finish(error.name(), true);
            } else {
                stream.shutdownOutput().addListener(done -> finish(error.name(), !done.isSuccess()));
            }
        });
    }

    protected final void removeHandshake() {
        // 先移除业务握手处理器，再移除解码器；解码器移除时会把 cumulation 中的
        // 业务字节转发给此时位于它后面的数据处理器。
        if (handshake != null && stream.pipeline().context(handshake) != null) stream.pipeline().remove(handshake);
        if (stream.pipeline().context(decoder) != null) stream.pipeline().remove(decoder);
    }

    protected final void beginFinDeadline() {
        if (finTimer == null) {
            finTimer = session.runtime().after(session.limits().drainMillis, () -> finish("fin_timeout", true));
        }
    }

    public void receiveDatagram(ByteBuf payload) {
        session.metrics().count("udp.drop.unknown");
        ReferenceCountUtil.release(payload);
    }

    protected final void trace(String action) {
        if (Boolean.getBoolean("tunnel.trace.flows")) {
            System.out.println("session=" + session.id() + " stream=" + streamId
                    + " mapping=" + mapping.id() + " event=" + action);
        }
    }

    /** 幂等终止入口：撤销期限、解绑、关闭流和本地通道、释放配额。R04/R07 */
    public void finish(String reason, boolean reset) {
        if (closed) return;
        closed = true;
        pool.cancel(openTimer);
        pool.cancel(finTimer);
        pool.remove(this);
        session.metrics().count("flow.close." + reason);
        trace(reason);
        if (stream.isOpen()) {
            if (reset) stream.shutdown(1).addListener(ignored -> stream.close());
            else stream.close();
        }
        if (local != null) local.close();
    }
}
