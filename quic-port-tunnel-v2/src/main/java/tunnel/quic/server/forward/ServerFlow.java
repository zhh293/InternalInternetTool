package tunnel.quic.server.forward;

/** 服务端访客流的公共生命周期，便于会话层统一计数和清理。R04/R06 */
public interface ServerFlow {
    boolean udp();

    boolean ready();

    long streamId();

    void finish(String reason, boolean reset);
}
