package tunnel.quic.protocol;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * port-tunnel/1 固定头和消息编解码。只依赖消息值类型，不依赖会话或通道业务。R02
 */
public final class Codec {
    public static final int HEADER = 9;
    public static final int MAX_BODY = 65536;
    public static final long MAX_STREAM_ID_VALUE = (1L << 62) - 1;
    public static final String ALPN = "port-tunnel/1";
    public static final String TCP_ALPN = "port-tunnel/1-tcp";

    private static final int MAGIC = 0x5054;
    private static final int VERSION = 1;
    private static final int SERIALIZER_JSON = 1;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private Codec() {
    }

    public enum Scope {
        /** 控制流：只接受 LOGIN..PONG。 */
        CONTROL,
        /** 子流握手：只接受 OPEN、OPEN_OK、OPEN_ERR。 */
        HANDSHAKE
    }

    public static ByteBuf encodeControl(ByteBufAllocator allocator, ControlMessage message) {
        ObjectNode body = controlBody(message);
        validateControl(message.type, body);
        return frame(allocator, message.type.id, body);
    }

    public static ByteBuf encodeOpen(ByteBufAllocator allocator, Open open) {
        ObjectNode body = JSON.createObjectNode()
                .put("streamId", Long.toString(open.streamId))
                .put("id", open.mappingId)
                .put("protocol", open.protocol);
        validateOpen(body);
        return frame(allocator, ControlMessage.Type.OPEN.id, body);
    }

    public static ByteBuf encodeOpenResult(ByteBufAllocator allocator, OpenResult result) {
        ObjectNode body;
        int type;
        if (result.ok) {
            body = JSON.createObjectNode();
            type = ControlMessage.Type.OPEN_OK.id;
        } else {
            body = JSON.createObjectNode().put("code", result.error.name());
            type = ControlMessage.Type.OPEN_ERR.id;
        }
        validateOpenResult(type, body);
        return frame(allocator, type, body);
    }

    public static ChannelFuture send(Channel channel, ControlMessage message) {
        return channel.writeAndFlush(encodeControl(channel.alloc(), message));
    }

    public static ChannelFuture sendOpen(Channel channel, Open open) {
        return channel.writeAndFlush(encodeOpen(channel.alloc(), open));
    }

    public static ChannelFuture sendOpenResult(Channel channel, OpenResult result) {
        return channel.writeAndFlush(encodeOpenResult(channel.alloc(), result));
    }

    private static ByteBuf frame(ByteBufAllocator allocator, int type, ObjectNode body) {
        try {
            byte[] json = JSON.writeValueAsBytes(body);
            require(json.length > 0 && json.length <= MAX_BODY);
            return allocator.ioBuffer(HEADER + json.length)
                    .writeShort(MAGIC)
                    .writeByte(VERSION)
                    .writeByte(type)
                    .writeByte(SERIALIZER_JSON)
                    .writeInt(json.length)
                    .writeBytes(json);
        } catch (IOException error) {
            throw new IllegalArgumentException("cannot encode frame", error);
        }
    }

    private static ObjectNode controlBody(ControlMessage message) {
        ObjectNode body = JSON.createObjectNode();
        switch (message.type) {
            case LOGIN:
                return body.put("clientId", message.clientId).put("credential", message.credential);
            case LOGIN_OK:
                return body.put("sessionId", message.sessionId).put("datagram", message.datagram);
            case REGISTER:
            case REGISTER_OK:
                body.put("seq", message.seq);
                ArrayNode mappings = body.putArray("mappings");
                for (MappingSpec mapping : message.mappings) {
                    mappings.addObject()
                            .put("id", mapping.id)
                            .put("protocol", mapping.protocol)
                            .put("remotePort", mapping.remotePort);
                }
                return body;
            case ERROR:
                body.put("seq", message.seq).put("code", message.error.name());
                if (message.mappingId != null) body.put("mappingId", message.mappingId);
                return body;
            case PING:
            case PONG:
                return body.put("seq", message.seq);
            default:
                throw new IllegalArgumentException("not a control message: " + message.type);
        }
    }

    private static void validateControl(ControlMessage.Type type, ObjectNode body) {
        switch (type) {
            case LOGIN:
                exact(body, "clientId", "credential");
                requireIdentifier(body.get("clientId").textValue());
                String credential = body.get("credential").textValue();
                require(credential != null && !credential.isEmpty() && credential.length() <= 4096);
                break;
            case LOGIN_OK:
                exact(body, "sessionId", "datagram");
                String id = body.get("sessionId").textValue();
                require(id != null && UUID.fromString(id).toString().equals(id));
                require(body.get("datagram").isBoolean());
                break;
            case REGISTER:
            case REGISTER_OK:
                exact(body, "seq", "mappings");
                sequence(body.get("seq"), 1);
                require(body.get("mappings").isArray());
                for (JsonNode mapping : body.get("mappings")) {
                    exactObject(mapping, "id", "protocol", "remotePort");
                    requireIdentifier(mapping.get("id").textValue());
                    requireProtocol(mapping.get("protocol").textValue());
                    JsonNode port = mapping.get("remotePort");
                    require(port.isIntegralNumber() && port.canConvertToInt());
                    require(port.intValue() >= 1 && port.intValue() <= 65535);
                }
                break;
            case ERROR:
                if (body.has("mappingId")) {
                    exact(body, "seq", "code", "mappingId");
                    requireIdentifier(body.get("mappingId").textValue());
                } else {
                    exact(body, "seq", "code");
                }
                sequence(body.get("seq"), 0);
                require(body.get("code").isTextual());
                ErrorCode.valueOf(body.get("code").textValue());
                break;
            case PING:
            case PONG:
                exact(body, "seq");
                sequence(body.get("seq"), 1);
                break;
            default:
                throw new IllegalArgumentException("unsupported control type");
        }
    }

    private static void validateOpen(ObjectNode body) {
        exact(body, "streamId", "id", "protocol");
        streamId(body.get("streamId").textValue());
        requireIdentifier(body.get("id").textValue());
        requireProtocol(body.get("protocol").textValue());
    }

    private static void validateOpenResult(int type, ObjectNode body) {
        if (type == ControlMessage.Type.OPEN_OK.id) {
            exact(body);
        } else if (type == ControlMessage.Type.OPEN_ERR.id) {
            exact(body, "code");
            require(body.get("code").isTextual());
            ErrorCode.valueOf(body.get("code").textValue());
        } else {
            throw new IllegalArgumentException("not a handshake message");
        }
    }

    private static void exact(ObjectNode body, String... names) {
        Set<String> expected = Set.of(names);
        require(body.size() == expected.size());
        for (String name : expected) require(body.hasNonNull(name));
    }

    private static void exactObject(JsonNode node, String... names) {
        require(node != null && node.isObject());
        exact((ObjectNode) node, names);
    }

    private static void sequence(JsonNode value, long minimum) {
        require(value != null && value.isIntegralNumber() && value.canConvertToLong());
        require(value.longValue() >= minimum);
    }

    private static void requireIdentifier(String value) {
        require(MappingSpec.validIdentifier(value));
    }

    private static void requireProtocol(String protocol) {
        require("tcp".equals(protocol) || "udp".equals(protocol));
    }

    public static long streamId(String value) {
        require(value != null && value.matches("0|[1-9][0-9]{0,18}"));
        long id = Long.parseLong(value);
        require(id <= MAX_STREAM_ID_VALUE);
        return id;
    }

    private static void require(boolean condition) {
        if (!condition) throw new IllegalArgumentException("invalid protocol frame");
    }

    /**
     * 流式解码器。控制模式输出 {@link ControlMessage}；握手模式输出 {@link Open} 或
     * {@link OpenResult}。握手处理器应在收到首帧后移除本解码器，ByteToMessageDecoder
     * 会把剩余 cumulation 作为原始 ByteBuf 交给下一个处理器。
     */
    public static final class Decoder extends ByteToMessageDecoder {
        private final Scope scope;
        private boolean handshakeDone;

        public Decoder(Scope scope) {
            this.scope = scope;
            setSingleDecode(scope == Scope.HANDSHAKE);
        }

        @Override
        protected void decode(ChannelHandlerContext context, ByteBuf bytes, List<Object> out) {
            if (scope == Scope.HANDSHAKE && handshakeDone) return;
            if (bytes.readableBytes() < HEADER) return;

            int start = bytes.readerIndex();
            require(bytes.getUnsignedShort(start) == MAGIC);
            require(bytes.getUnsignedByte(start + 2) == VERSION);
            require(bytes.getUnsignedByte(start + 4) == SERIALIZER_JSON);
            int typeId = bytes.getUnsignedByte(start + 3);
            long bodySize = bytes.getUnsignedInt(start + 5);
            require(bodySize > 0 && bodySize <= MAX_BODY);
            if (bytes.readableBytes() < HEADER + bodySize) return;

            byte[] raw = new byte[(int) bodySize];
            bytes.skipBytes(HEADER).readBytes(raw);
            ObjectNode body = parse(raw);

            if (scope == Scope.CONTROL) {
                ControlMessage.Type type = ControlMessage.Type.fromId(typeId);
                require(type.id <= ControlMessage.Type.PONG.id);
                validateControl(type, body);
                out.add(decodeControl(type, body));
            } else {
                ControlMessage.Type type = ControlMessage.Type.fromId(typeId);
                require(type.id >= ControlMessage.Type.OPEN.id);
                if (type == ControlMessage.Type.OPEN) {
                    validateOpen(body);
                    // OPEN 本身不带业务数据；同一次读取的尾随字节必须拒绝。
                    require(!bytes.isReadable());
                    out.add(new Open(streamId(body.get("streamId").textValue()),
                            body.get("id").textValue(), body.get("protocol").textValue()));
                } else {
                    validateOpenResult(typeId, body);
                    out.add(type == ControlMessage.Type.OPEN_OK
                            ? OpenResult.ok()
                            : OpenResult.error(ErrorCode.valueOf(body.get("code").textValue())));
                }
                handshakeDone = true;
            }
        }

        private static ObjectNode parse(byte[] raw) {
            try {
                String utf8 = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(raw)).toString();
                JsonNode parsed = JSON.readTree(utf8);
                require(parsed instanceof ObjectNode);
                return (ObjectNode) parsed;
            } catch (IOException | RuntimeException error) {
                if (error instanceof IllegalArgumentException) throw (IllegalArgumentException) error;
                throw new IllegalArgumentException("invalid JSON body", error);
            }
        }

        private static ControlMessage decodeControl(ControlMessage.Type type, ObjectNode body) {
            switch (type) {
                case LOGIN:
                    return ControlMessage.login(body.get("clientId").textValue(),
                            body.get("credential").textValue());
                case LOGIN_OK:
                    return ControlMessage.loginOk(body.get("sessionId").textValue(), body.get("datagram").booleanValue());
                case REGISTER:
                case REGISTER_OK: {
                    List<MappingSpec> mappings = new ArrayList<>();
                    for (JsonNode mapping : body.get("mappings")) {
                        mappings.add(new MappingSpec(mapping.get("id").textValue(),
                                mapping.get("protocol").textValue(), mapping.get("remotePort").intValue()));
                    }
                    long seq = body.get("seq").longValue();
                    return type == ControlMessage.Type.REGISTER
                            ? ControlMessage.register(seq, mappings)
                            : ControlMessage.registerOk(seq, mappings);
                }
                case ERROR:
                    return ControlMessage.error(body.get("seq").longValue(),
                            ErrorCode.valueOf(body.get("code").textValue()),
                            body.has("mappingId") ? body.get("mappingId").textValue() : null);
                case PING:
                    return ControlMessage.ping(body.get("seq").longValue());
                case PONG:
                    return ControlMessage.pong(body.get("seq").longValue());
                default:
                    throw new IllegalArgumentException("unsupported control message");
            }
        }
    }
}
