package tunnel.quic.transport;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.WriteBufferWaterMark;

/**
 * 一条隧道逻辑流的统一视图。QUIC 原生双向流和 TCP/TLS 内部 Mux 流都实现本接口。
 * 会话、MUX、访客转发层只依赖本接口，不再出现 QuicStreamChannel。R04/R05/R09
 */
public interface TunnelChannel extends Channel {
    /** 连接内唯一的逻辑流编号；控制流固定为 0。 */
    long streamId();

    /** 半关闭写方向；TCP/TLS 由 Mux 的 FIN 帧实现。 */
    ChannelFuture shutdownOutput();

    /** 异常终止；QUIC 映射为 RESET_STREAM，TCP/TLS 映射为 CLOSE。 */
    ChannelFuture shutdown(int code);

    static WriteBufferWaterMark waterMark(int chunk) {
        return new WriteBufferWaterMark(chunk, 4 * chunk);
    }
}
