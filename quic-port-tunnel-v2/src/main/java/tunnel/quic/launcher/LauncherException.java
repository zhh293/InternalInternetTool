package tunnel.quic.launcher;

import java.util.List;
import java.util.Map;

/** 启动面板 API 的结构化错误。 */
public final class LauncherException extends Exception {
    public final int status;
    public final String code;
    public final List<Map<String, String>> errors;

    public LauncherException(int status, String code, String message) {
        this(status, code, message, List.of());
    }

    public LauncherException(int status, String code, String message, List<Map<String, String>> errors) {
        super(message);
        this.status = status;
        this.code = code;
        this.errors = errors == null ? List.of() : List.copyOf(errors);
    }
}
