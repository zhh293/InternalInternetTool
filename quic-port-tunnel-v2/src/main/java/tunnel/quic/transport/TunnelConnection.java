package tunnel.quic.transport;

import io.netty.buffer.ByteBuf;
import io.netty.channel.EventLoop;

import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * 一条已完成认证握手的逻辑隧道连接。QUIC 实现包装一个 QuicChannel；TCP/TLS 实现
 * 包装一条 TLS 连接及其内部 Mux。会话层只依赖本接口。R01/R04/R06/R07
 */
public interface TunnelConnection {
    enum SendResult {
        ACCEPTED,
        FULL,
        OVERSIZE,
        CLOSED,
        FAILED
    }

    EventLoop eventLoop();

    boolean isActive();

    /** 0 表示不支持数据报；TCP/TLS 使用内部 DATAGRAM 帧。 */
    int datagramLimit();

    /** 由本端创建一条新的双向逻辑流。 */
    CompletionStage<TunnelChannel> openStream();

    /** 对端新开的流；未设置时实现要缓存，避免竞态丢流。 */
    void streamHandler(Consumer<TunnelChannel> handler);

    /** 收到的数据报（已去掉连接级封装），处理器负责释放 payload。 */
    void datagramHandler(BiConsumer<Long, ByteBuf> handler);

    /** 连接关闭/异常；每个连接最多回调一次。 */
    void closeHandler(Consumer<Throwable> handler);

    /** 发送数据报；payload 所有权仍归调用方，实现可消费其可读字节。 */
    SendResult sendDatagram(long streamId, ByteBuf payload);

    /** QUIC 可输出 path stats；TCP/TLS 默认无操作。 */
    default void pathStats() {
    }

    void close();
}
