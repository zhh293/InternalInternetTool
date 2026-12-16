package tunnel.quic.client.mux;

import io.netty.channel.ChannelHandler;
import io.netty.util.Timeout;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.client.session.ClientSession;
import tunnel.quic.core.Metrics;
import tunnel.quic.protocol.Codec;
import tunnel.quic.protocol.Open;
import tunnel.quic.transport.TunnelChannel;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 客户端会话的 MUX 池：按会话限制 TCP/UDP 活动数和建连中数量，
 * 以原生 streamId 作为唯一索引。R04/R05/R06
 */
public final class MuxPool {
    private final ClientSession session;
    private final Settings.Limits limits;
    private final Metrics metrics;
    private final Map<Long, Mux> muxes = new HashMap<>();
    private final Set<Runnable> tcpWaiters = new LinkedHashSet<>();
    private int tcp;
    private int udp;
    private int opening;
    private int tcpBytes;
    private int udpPackets;
    private int udpBytes;
    private boolean wakeScheduled;
    private boolean closed;

    public MuxPool(ClientSession session) {
        this.session = session;
        this.limits = session.limits();
        this.metrics = session.metrics();
    }

    ClientSession session() {
        return session;
    }

    public Mux admit(Open open, Settings.Mapping mapping, TunnelChannel stream,
                     Codec.Decoder decoder, ChannelHandler handshake) {
        if (closed || opening >= limits.opening) {
            metrics.count("flow.reject.capacity");
            return null;
        }
        boolean udpFlow = mapping.udp();
        if (udpFlow ? udp >= limits.udp : tcp >= limits.tcp) {
            metrics.count("flow.reject.capacity");
            return null;
        }
        if (muxes.containsKey(open.streamId)) {
            metrics.count("flow.reject.duplicate");
            return null;
        }
        Mux mux = udpFlow
                ? new UdpMux(this, mapping, stream, decoder, handshake)
                : new TcpMux(this, mapping, stream, decoder, handshake);
        muxes.put(open.streamId, mux);
        ++opening;
        if (udpFlow) ++udp;
        else ++tcp;
        metrics.add("opening", 1);
        mux.begin();
        try {
            mux.start();
        } catch (RuntimeException error) {
            mux.finish("mux_start", true);
            throw error;
        }
        return mux;
    }

    void activated(Mux mux) {
        if (closed || !muxes.containsKey(mux.streamId())) return;
        --opening;
        metrics.add("opening", -1);
        metrics.add(mux.udp() ? "active.udp" : "active.tcp", 1);
    }

    void remove(Mux mux) {
        if (muxes.remove(mux.streamId(), mux)) {
            if (mux.udp()) --udp;
            else --tcp;
            if (mux.ready()) {
                metrics.add(mux.udp() ? "active.udp" : "active.tcp", -1);
            } else {
                --opening;
                metrics.add("opening", -1);
            }
        }
        if (session.draining() && tcp == 0) session.muxesDrained();
    }

    public UdpMux udp(long streamId) {
        Mux mux = muxes.get(streamId);
        return mux instanceof UdpMux ? (UdpMux) mux : null;
    }

    public Mux get(long streamId) {
        return muxes.get(streamId);
    }

    public void drain() {
        if (closed) return;
        for (Mux mux : List.copyOf(muxes.values())) {
            if (mux.udp() || !mux.ready()) mux.finish("draining", true);
        }
        if (tcp == 0) session.muxesDrained();
    }

    public void closeAll(String reason) {
        if (closed) return;
        closed = true;
        for (Mux mux : List.copyOf(muxes.values())) mux.finish(reason, true);
    }

    public boolean closed() {
        return closed;
    }

    public int activeTcp() {
        return tcp;
    }

    /** 以下只读计数供面板在会话 EventLoop 上采集。R10 */
    public int activeUdp() {
        return udp;
    }

    public int opening() {
        return opening;
    }

    public int size() {
        return muxes.size();
    }

    public int tcpBytes() {
        return tcpBytes;
    }

    public int udpPackets() {
        return udpPackets;
    }

    public int udpBytes() {
        return udpBytes;
    }

    boolean reserveTcp(String direction, int bytes) {
        if (tcpBytes + bytes > limits.tcpBudget) return false;
        tcpBytes += bytes;
        metrics.add("tcp.bytes." + direction, bytes);
        metrics.max("tcp.peak", tcpBytes);
        return true;
    }

    void releaseTcp(String direction, int bytes) {
        tcpBytes -= bytes;
        metrics.add("tcp.bytes." + direction, -bytes);
        if (bytes == 0 || tcpWaiters.isEmpty() || wakeScheduled || closed) return;
        wakeScheduled = true;
        session.execute(() -> {
            wakeScheduled = false;
            List<Runnable> waiting = List.copyOf(tcpWaiters);
            tcpWaiters.clear();
            for (Runnable waiter : waiting) waiter.run();
        });
    }

    void waitForTcp(Runnable waiter) {
        tcpWaiters.add(waiter);
    }

    void cancelTcpWait(Runnable waiter) {
        tcpWaiters.remove(waiter);
    }

    boolean reserveDatagram(Mux mux, int bytes) {
        if (mux.udpPackets >= limits.udpAssociationPackets
                || mux.udpBytes + bytes > limits.udpAssociationBytes) {
            metrics.count("udp.drop.association_limit");
            return false;
        }
        if (udpPackets >= limits.udpSessionPackets || udpBytes + bytes > limits.udpSessionBytes) {
            metrics.count("udp.drop.session_limit");
            return false;
        }
        ++udpPackets;
        ++mux.udpPackets;
        udpBytes += bytes;
        mux.udpBytes += bytes;
        metrics.add("udp.packets", 1);
        metrics.add("udp.bytes", bytes);
        metrics.addTotal("total.bytes", bytes);
        metrics.addTotal("total.udp.bytes", bytes);
        metrics.max("udp.peak.bytes", udpBytes);
        return true;
    }

    void releaseDatagram(Mux mux, int bytes) {
        --udpPackets;
        --mux.udpPackets;
        udpBytes -= bytes;
        mux.udpBytes -= bytes;
        metrics.add("udp.packets", -1);
        metrics.add("udp.bytes", -bytes);
    }

    void cancel(Timeout timeout) {
        session.runtime().cancel(timeout);
    }
}
