package common;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Structured communication protocol message transmitted as a 4-byte length-prefixed
 * UTF-8 JSON frame over TCP sockets.
 */
public class Message {

    private static final int MAX_FRAME_SIZE_BYTES = 16 * 1024 * 1024; // 16 MB safety limit

    private final MessageType type;
    private final String senderId;
    private final String correlationId;
    private final long timestamp;
    private final Map<String, String> payload;

    public Message(MessageType type, String senderId) {
        this(type, senderId, null, System.currentTimeMillis(), new LinkedHashMap<>());
    }

    public Message(MessageType type, String senderId, Map<String, String> payload) {
        this(type, senderId, null, System.currentTimeMillis(), payload);
    }

    public Message(MessageType type, String senderId, String correlationId,
                   long timestamp, Map<String, String> payload) {
        this.type = type;
        this.senderId = senderId != null ? senderId : "";
        this.correlationId = correlationId != null ? correlationId : "";
        this.timestamp = timestamp;
        this.payload = payload != null ? new LinkedHashMap<>(payload) : new LinkedHashMap<>();
    }

    public MessageType getType() {
        return type;
    }

    public String getSenderId() {
        return senderId;
    }

    public String getCorrelationId() {
        return correlationId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public Map<String, String> getPayload() {
        return payload;
    }

    public String get(String key) {
        return payload.get(key);
    }

    public String getOrDefault(String key, String defaultValue) {
        return payload.getOrDefault(key, defaultValue);
    }

    public Message put(String key, String value) {
        if (key != null && value != null) {
            payload.put(key, value);
        }
        return this;
    }

    /**
     * Writes this message as a length-prefixed JSON frame to the output stream.
     */
    // [SOCKET] Frame and write one length-prefixed JSON message to a TCP output stream
    public void writeTo(DataOutputStream out) throws IOException {
        byte[] jsonBytes = toJson().getBytes(StandardCharsets.UTF_8);
        if (jsonBytes.length > MAX_FRAME_SIZE_BYTES) {
            throw new IOException("Message frame exceeds max size: " + jsonBytes.length);
        }
        out.writeInt(jsonBytes.length); // [SOCKET] 4-byte frame length header
        out.write(jsonBytes);           // [SOCKET] UTF-8 JSON payload
        out.flush();
    }

    /**
     * Reads one length-prefixed JSON frame from the input stream.
     * Returns null on clean EOF before reading a frame header.
     */
    // [SOCKET] Read one length-prefixed JSON frame from a TCP input stream
    public static Message readFrom(DataInputStream in) throws IOException {
        int length;
        try {
            length = in.readInt(); // [SOCKET] Read 4-byte frame length header
        } catch (EOFException e) {
            return null;
        }
        if (length <= 0 || length > MAX_FRAME_SIZE_BYTES) {
            throw new IOException("Invalid message frame length: " + length);
        }
        byte[] jsonBytes = new byte[length];
        in.readFully(jsonBytes); // [SOCKET] Read exact N payload bytes
        String json = new String(jsonBytes, StandardCharsets.UTF_8);
        return fromJson(json);
    }

    /**
     * Serializes this message into a JSON object string.
     */
    public String toJson() {
        StringBuilder sb = new StringBuilder(256);
        sb.append('{');
        sb.append("\"type\":\"").append(escapeJson(type.name())).append("\",");
        sb.append("\"senderId\":\"").append(escapeJson(senderId)).append("\",");
        sb.append("\"correlationId\":\"").append(escapeJson(correlationId)).append("\",");
        sb.append("\"timestamp\":").append(timestamp).append(',');
        sb.append("\"payload\":{");
        boolean first = true;
        for (Map.Entry<String, String> entry : payload.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append('"').append(escapeJson(entry.getKey())).append("\":");
            if (entry.getValue() == null) {
                sb.append("null");
            } else {
                sb.append('"').append(escapeJson(entry.getValue())).append('"');
            }
        }
        sb.append("}}");
        return sb.toString();
    }

    /**
     * Deserializes a Message from a JSON string.
     */
    public static Message fromJson(String json) throws IOException {
        try {
            JsonParser parser = new JsonParser(json);
            Map<String, Object> root = parser.parseObject();
            String typeStr = asString(root.get("type"));
            if (typeStr == null) {
                throw new IOException("Missing 'type' field in JSON message");
            }
            MessageType type = MessageType.valueOf(typeStr);
            String senderId = asString(root.get("senderId"));
            String correlationId = asString(root.get("correlationId"));
            Object tsObj = root.get("timestamp");
            long timestamp = tsObj instanceof Number ? ((Number) tsObj).longValue() : System.currentTimeMillis();

            Map<String, String> payloadMap = new LinkedHashMap<>();
            Object payloadObj = root.get("payload");
            if (payloadObj instanceof Map<?, ?> rawMap) {
                for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
                    if (entry.getKey() != null && entry.getValue() != null) {
                        payloadMap.put(String.valueOf(entry.getKey()), String.valueOf(entry.getValue()));
                    }
                }
            }
            return new Message(type, senderId, correlationId, timestamp, payloadMap);
        } catch (IOException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException("Failed to parse JSON message: " + e.getMessage(), e);
        }
    }

    private static String asString(Object obj) {
        return obj == null ? "" : String.valueOf(obj);
    }

    public static String escapeJson(String s) {
        if (s == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(s.length() + 16);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    /**
     * Lightweight RFC-8259 JSON parser for message frames with zero external dependencies.
     */
    private static final class JsonParser {
        private final String input;
        private int pos;

        JsonParser(String input) {
            this.input = input;
            this.pos = 0;
        }

        Map<String, Object> parseObject() throws IOException {
            skipWhitespace();
            expect('{');
            Map<String, Object> map = new LinkedHashMap<>();
            skipWhitespace();
            if (peek('}')) {
                pos++;
                return map;
            }
            while (true) {
                skipWhitespace();
                String key = parseString();
                skipWhitespace();
                expect(':');
                skipWhitespace();
                Object value = parseValue();
                map.put(key, value);
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else if (peek('}')) {
                    pos++;
                    break;
                } else {
                    throw new IOException("Expected ',' or '}' at position " + pos);
                }
            }
            return map;
        }

        private Object parseValue() throws IOException {
            skipWhitespace();
            if (pos >= input.length()) {
                throw new IOException("Unexpected end of JSON");
            }
            char c = input.charAt(pos);
            return switch (c) {
                case '"' -> parseString();
                case '{' -> parseObject();
                case 't' -> parseLiteral("true", Boolean.TRUE);
                case 'f' -> parseLiteral("false", Boolean.FALSE);
                case 'n' -> parseLiteral("null", null);
                default -> {
                    if (c == '-' || Character.isDigit(c)) {
                        yield parseNumber();
                    }
                    throw new IOException("Unexpected character '" + c + "' at position " + pos);
                }
            };
        }

        private String parseString() throws IOException {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (pos < input.length()) {
                char c = input.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= input.length()) {
                        throw new IOException("Unterminated escape sequence");
                    }
                    char esc = input.charAt(pos++);
                    switch (esc) {
                        case '"' -> sb.append('"');
                        case '\\' -> sb.append('\\');
                        case '/' -> sb.append('/');
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > input.length()) {
                                throw new IOException("Invalid unicode escape");
                            }
                            String hex = input.substring(pos, pos + 4);
                            sb.append((char) Integer.parseInt(hex, 16));
                            pos += 4;
                        }
                        default -> throw new IOException("Invalid escape character: \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IOException("Unterminated JSON string");
        }

        private Number parseNumber() throws IOException {
            int start = pos;
            if (input.charAt(pos) == '-') {
                pos++;
            }
            while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                pos++;
            }
            boolean isFloat = false;
            if (pos < input.length() && input.charAt(pos) == '.') {
                isFloat = true;
                pos++;
                while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            if (pos < input.length() && (input.charAt(pos) == 'e' || input.charAt(pos) == 'E')) {
                isFloat = true;
                pos++;
                if (pos < input.length() && (input.charAt(pos) == '+' || input.charAt(pos) == '-')) {
                    pos++;
                }
                while (pos < input.length() && Character.isDigit(input.charAt(pos))) {
                    pos++;
                }
            }
            String numStr = input.substring(start, pos);
            try {
                return isFloat ? Double.parseDouble(numStr) : Long.parseLong(numStr);
            } catch (NumberFormatException e) {
                throw new IOException("Invalid number: " + numStr, e);
            }
        }

        private Object parseLiteral(String literal, Object value) throws IOException {
            if (!input.startsWith(literal, pos)) {
                throw new IOException("Expected '" + literal + "' at position " + pos);
            }
            pos += literal.length();
            return value;
        }

        private void skipWhitespace() {
            while (pos < input.length() && Character.isWhitespace(input.charAt(pos))) {
                pos++;
            }
        }

        private boolean peek(char expected) {
            return pos < input.length() && input.charAt(pos) == expected;
        }

        private void expect(char expected) throws IOException {
            if (pos >= input.length() || input.charAt(pos) != expected) {
                throw new IOException("Expected '" + expected + "' at position " + pos);
            }
            pos++;
        }
    }

    @Override
    public String toString() {
        return String.format("Message{type=%s, sender='%s', payloadKeys=%s}",
                type, senderId, payload.keySet());
    }
}
