package tunnel.quic.launcher;

import java.util.Map;

/** 本地启动/管理面板共用的服务端接口：启动器、服务端启动器与一键部署管理台。 */
interface LauncherBackend extends AutoCloseable {
    String healthRole();

    Map<String, Object> schema();

    Map<String, Object> currentConfig();

    Map<String, Object> save(Map<String, Object> form) throws LauncherException;

    Map<String, Object> start(Map<String, Object> form) throws LauncherException;

    Map<String, Object> stop();

    Map<String, Object> status();

    Map<String, Object> importFile(String kind, String content, String fileName) throws LauncherException;

    @Override
    void close();
}
