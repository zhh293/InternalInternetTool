package tunnel.quic.protocol;

/** 控制流和开流握手中出现的错误码。R02 */
public enum ErrorCode {
    AUTH,
    SESSION_BUSY,
    BAD_STATE,
    INVALID_MAPPING,
    FORBIDDEN,
    CONFLICT,
    UNSUPPORTED,
    BIND_FAILED,
    UNKNOWN_MAPPING,
    CAPACITY,
    CONNECT_TIMEOUT,
    CONNECT_FAILED
}
