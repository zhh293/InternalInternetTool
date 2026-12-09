package tunnel.quic.transport.tcp;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.ssl.SslHandshakeCompletionEvent;
import tunnel.quic.bootstrap.Settings;

import java.util.function.Consumer;

/** TLS 握手完成后才把连接交给会话层，保证 LOGIN 一定运行在加密通道上。 */
final class TcpHandshake extends ChannelInboundHandlerAdapter {
    private final Settings.Limits limits;
    private final String role;
    private final Consumer<TcpTunnelConnection> ready;
    private final Consumer<Throwable> failed;
    private boolean done;

    TcpHandshake(Settings.Limits limits, String role,
                 Consumer<TcpTunnelConnection> ready, Consumer<Throwable> failed) {
        this.limits = limits;
        this.role = role;
        this.ready = ready;
        this.failed = failed;
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext context, Object event) throws Exception {
        if (!(event instanceof SslHandshakeCompletionEvent) || done) {
            context.fireUserEventTriggered(event);
            return;
        }
        done = true;
        SslHandshakeCompletionEvent handshake = (SslHandshakeCompletionEvent) event;
        if (!handshake.isSuccess()) {
            if (failed != null) failed.accept(handshake.cause());
            context.close();
            return;
        }
        TcpTunnelConnection connection = new TcpTunnelConnection(context.channel(), limits, role);
        context.pipeline().addLast(connection);
        context.pipeline().remove(this);
        try {
            ready.accept(connection);
        } catch (RuntimeException error) {
            if (failed != null) failed.accept(error);
            context.close();
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
        if (!done && failed != null) failed.accept(cause);
        context.close();
    }
}
