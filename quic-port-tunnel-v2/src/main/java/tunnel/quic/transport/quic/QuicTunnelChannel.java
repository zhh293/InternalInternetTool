package tunnel.quic.transport.quic;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.handler.codec.quic.QuicStreamChannel;
import tunnel.quic.bootstrap.Settings;
import tunnel.quic.transport.DelegatingChannel;

/** QuicStreamChannel 的 TunnelChannel 适配器。R04/R05 */
public final class QuicTunnelChannel extends DelegatingChannel {
    private final QuicStreamChannel stream;

    public QuicTunnelChannel(QuicStreamChannel stream, Settings.Limits limits) {
        this.stream = stream;
        QuicChannelAdapter.stream(stream, limits, true);
    }

    @Override
    protected Channel delegate() {
        return stream;
    }

    @Override
    public long streamId() {
        return stream.streamId();
    }

    @Override
    public ChannelFuture shutdownOutput() {
        return stream.shutdownOutput();
    }

    @Override
    public ChannelFuture shutdown(int code) {
        return stream.shutdown(code);
    }
}
