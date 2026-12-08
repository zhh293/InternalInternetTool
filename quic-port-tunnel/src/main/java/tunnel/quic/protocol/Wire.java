package tunnel.quic.protocol;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public final class Wire {
    public static final int HEADER = 9;
    public static final int MAX_BODY = 65536;
    public static final int DATAGRAM_HEADER = 8;
    public static final long MAX_STREAM_ID = (1L << 62) - 1;
    public static final String ALPN = "port-tunnel/1";
    private static final int MAGIC = 0x5054;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private Wire() {}

    public enum Type {
        LOGIN(1), LOGIN_OK(2), REGISTER(3), REGISTER_OK(4), ERROR(5),
        PING(6), PONG(7), OPEN(8), OPEN_OK(9), OPEN_ERR(10);

        final int id;
        Type(int id) { this.id = id; }
        static Type from(int id) {
            for (Type type : values()) if (type.id == id) return type;
            throw new IllegalArgumentException("unknown message type");
        }
    }

    public enum Error {
        AUTH, SESSION_BUSY, BAD_STATE, INVALID_MAPPING, FORBIDDEN, CONFLICT, UNSUPPORTED,
        BIND_FAILED, UNKNOWN_MAPPING, CAPACITY, CONNECT_TIMEOUT, CONNECT_FAILED
    }

    public static final class Frame {
        public final Type type;
        public final ObjectNode body;

        Frame(Type type, ObjectNode body) {
            this.type = type;
            this.body = body;
        }

        public String string(String key) { return body.get(key).textValue(); }
        public long number(String key) { return body.get(key).longValue(); }
    }

    public static ObjectNode object() { return JSON.createObjectNode(); }

    public static boolean identifier(String value) {
        return value != null && value.matches("[A-Za-z0-9_-]{1,64}");
    }

    public static boolean protocol(String value) {
        return "tcp".equals(value) || "udp".equals(value);
    }

    public static long streamId(String value) {
        if (value == null || !value.matches("0|[1-9][0-9]{0,18}")) {
            throw new IllegalArgumentException("invalid stream ID");
        }
        long id = Long.parseLong(value);
        require(id <= MAX_STREAM_ID);
        return id;
    }

    public static ByteBuf encode(Channel channel, Type type, ObjectNode body) {
        try {
            validate(type, body);
            byte[] bytes = JSON.writeValueAsBytes(body);
            require(bytes.length > 0 && bytes.length <= MAX_BODY);
            return channel.alloc().ioBuffer(HEADER + bytes.length)
                    .writeShort(MAGIC).writeByte(1).writeByte(type.id).writeByte(1)
                    .writeInt(bytes.length).writeBytes(bytes);
        } catch (IOException e) {
            throw new IllegalArgumentException("cannot encode frame", e);
        }
    }

    public static ChannelFuture send(Channel channel, Type type, ObjectNode body) {
        return channel.writeAndFlush(encode(channel, type, body));
    }

    public static final class Decoder extends ByteToMessageDecoder {
        private final boolean handshake;
        private boolean decoded;

        public Decoder(boolean handshake) {
            this.handshake = handshake;
            setSingleDecode(handshake);
        }

        @Override
        protected void decode(ChannelHandlerContext ctx, ByteBuf bytes, List<Object> out) throws Exception {
            if (handshake && decoded) {
                require(!bytes.isReadable());
                return;
            }
            if (bytes.readableBytes() < HEADER) return;
            int start = bytes.readerIndex();
            require(bytes.getUnsignedShort(start) == MAGIC && bytes.getUnsignedByte(start + 2) == 1
                    && bytes.getUnsignedByte(start + 4) == 1);
            Type type = Type.from(bytes.getUnsignedByte(start + 3));
            long bodySize = bytes.getUnsignedInt(start + 5);
            require(bodySize > 0 && bodySize <= MAX_BODY);
            if (bytes.readableBytes() < HEADER + bodySize) return;
            byte[] body = new byte[(int) bodySize];
            bytes.skipBytes(HEADER).readBytes(body);
            String utf8 = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
            JsonNode parsed = JSON.readTree(utf8);
            require(parsed instanceof ObjectNode);
            ObjectNode object = (ObjectNode) parsed;
            validate(type, object);
            require(!handshake || type != Type.OPEN || !bytes.isReadable());
            decoded = true;
            out.add(new Frame(type, object));
        }
    }

    private static void validate(Type type, ObjectNode body) {
        switch (type) {
            case LOGIN:
                fields(body, "clientId", "credential");
                require(identifier(body.path("clientId").textValue()));
                String credential = body.path("credential").textValue();
                require(credential != null && !credential.isEmpty() && credential.length() <= 4096);
                break;
            case LOGIN_OK:
                fields(body, "sessionId", "datagram");
                String id = body.path("sessionId").textValue();
                require(id != null && UUID.fromString(id).toString().equals(id));
                require(body.path("datagram").isBoolean());
                break;
            case REGISTER:
            case REGISTER_OK:
                fields(body, "seq", "mappings");
                sequence(body, 1);
                require(body.path("mappings").isArray());
                for (JsonNode mapping : body.path("mappings")) {
                    fields(mapping, "id", "protocol", "remotePort");
                    require(identifier(mapping.path("id").textValue()));
                    require(protocol(mapping.path("protocol").textValue()));
                    JsonNode port = mapping.path("remotePort");
                    require(port.isIntegralNumber() && port.canConvertToInt());
                }
                break;
            case ERROR:
                if (body.has("mappingId")) {
                    fields(body, "seq", "code", "mappingId");
                    require(identifier(body.path("mappingId").textValue()));
                } else {
                    fields(body, "seq", "code");
                }
                sequence(body, 0);
                errorCode(body);
                break;
            case PING:
            case PONG:
                fields(body, "seq");
                sequence(body, 1);
                break;
            case OPEN:
                fields(body, "streamId", "id", "protocol");
                streamId(body.path("streamId").textValue());
                require(identifier(body.path("id").textValue()) && protocol(body.path("protocol").textValue()));
                break;
            case OPEN_OK:
                fields(body);
                break;
            case OPEN_ERR:
                fields(body, "code");
                errorCode(body);
                break;
            default:
                throw new IllegalArgumentException("unsupported message");
        }
    }

    private static void fields(JsonNode body, String... names) {
        Set<String> allowed = Set.of(names);
        require(body.isObject() && body.size() == allowed.size());
        for (String field : allowed) require(body.hasNonNull(field));
    }

    private static void sequence(JsonNode body, long minimum) {
        JsonNode seq = body.path("seq");
        require(seq.isIntegralNumber() && seq.canConvertToLong() && seq.longValue() >= minimum);
    }

    private static void errorCode(JsonNode body) {
        require(body.path("code").isTextual());
        Error.valueOf(body.path("code").textValue());
    }

    private static void require(boolean condition) {
        if (!condition) throw new IllegalArgumentException("invalid protocol frame");
    }
}

