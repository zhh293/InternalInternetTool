package tunnel.quic.panel;

import java.util.Map;
import java.util.concurrent.CompletionStage;

/**
 * 面板数据源：只读、异步、可重复调用。实现必须通过各连接 EventLoop 采集状态，
 * 不得在调用线程直接读写会话字段。R10
 */
public interface PanelSource {
    /** client 或 server。 */
    String role();

    int refreshMillis();

    long startedAt();

    /** 一次完整快照；字段集合见 specs/panel.md。 */
    CompletionStage<Map<String, Object>> snapshot();
}
