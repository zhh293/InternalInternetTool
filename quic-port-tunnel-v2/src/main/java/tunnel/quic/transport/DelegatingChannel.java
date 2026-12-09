package tunnel.quic.transport;

import io.netty.channel.Channel;
import io.netty.channel.ChannelConfig;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelId;
import io.netty.channel.ChannelMetadata;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoop;
import io.netty.util.Attribute;
import io.netty.util.AttributeKey;

import java.net.SocketAddress;

/** 把 Netty Channel 的通用属性委托给具体实现，TunnelChannel 只补充 streamId/关闭语义。 */
public abstract class DelegatingChannel implements TunnelChannel {
    protected abstract Channel delegate();

    @Override
    public ChannelId id() {
        return delegate().id();
    }

    @Override
    public EventLoop eventLoop() {
        return delegate().eventLoop();
    }

    @Override
    public Channel parent() {
        return delegate().parent();
    }

    @Override
    public ChannelConfig config() {
        return delegate().config();
    }

    @Override
    public boolean isOpen() {
        return delegate().isOpen();
    }

    @Override
    public boolean isRegistered() {
        return delegate().isRegistered();
    }

    @Override
    public boolean isActive() {
        return delegate().isActive();
    }

    @Override
    public boolean isWritable() {
        return delegate().isWritable();
    }

    @Override
    public long bytesBeforeWritable() {
        return delegate().bytesBeforeWritable();
    }

    @Override
    public long bytesBeforeUnwritable() {
        return delegate().bytesBeforeUnwritable();
    }

    @Override
    public ChannelMetadata metadata() {
        return delegate().metadata();
    }

    @Override
    public SocketAddress localAddress() {
        return delegate().localAddress();
    }

    @Override
    public SocketAddress remoteAddress() {
        return delegate().remoteAddress();
    }

    @Override
    public ChannelFuture closeFuture() {
        return delegate().closeFuture();
    }

    @Override
    public Channel.Unsafe unsafe() {
        return delegate().unsafe();
    }

    @Override
    public ChannelPipeline pipeline() {
        return delegate().pipeline();
    }

    @Override
    public <T> Attribute<T> attr(AttributeKey<T> key) {
        return delegate().attr(key);
    }

    @Override
    public <T> boolean hasAttr(AttributeKey<T> key) {
        return delegate().hasAttr(key);
    }

    @Override
    public int compareTo(Channel other) {
        return delegate().compareTo(other);
    }
}
