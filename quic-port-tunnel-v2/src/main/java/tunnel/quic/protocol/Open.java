package tunnel.quic.protocol;

/** 服务端新建双向流的首帧。R04 */
public final class Open {
    public final long streamId;
    public final String mappingId;
    public final String protocol;

    public Open(long streamId, String mappingId, String protocol) {
        if (streamId < 0 || streamId > Codec.MAX_STREAM_ID_VALUE) throw new IllegalArgumentException("invalid stream id");
        if (!MappingSpec.validIdentifier(mappingId)) throw new IllegalArgumentException("invalid mapping id");
        if (!"tcp".equals(protocol) && !"udp".equals(protocol)) {
            throw new IllegalArgumentException("invalid protocol");
        }
        this.streamId = streamId;
        this.mappingId = mappingId;
        this.protocol = protocol;
    }
}
