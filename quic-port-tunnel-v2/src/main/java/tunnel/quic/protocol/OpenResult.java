package tunnel.quic.protocol;

/** 开流握手的对端结果。R04 */
public final class OpenResult {
    public final boolean ok;
    public final ErrorCode error;

    private OpenResult(boolean ok, ErrorCode error) {
        this.ok = ok;
        this.error = error;
    }

    public static OpenResult ok() {
        return new OpenResult(true, null);
    }

    public static OpenResult error(ErrorCode error) {
        if (error == null) throw new IllegalArgumentException("missing error code");
        return new OpenResult(false, error);
    }
}
