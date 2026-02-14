package com.example.asyncnet.learning.protocol;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Shared JSON utility for message serialization/parsing.
 * 메시지 직렬화/파싱을 위한 공용 JSON 유틸리티이다.
 */
public final class JsonSupport {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private JsonSupport() {
    }

    /**
     * Serializes message to JSON bytes.
     * 메시지를 JSON 바이트로 직렬화한다.
     *
     * @param message domain message
     * @param message 도메인 메시지
     * @return UTF-8 JSON bytes
     * @return UTF-8 JSON 바이트
     * @throws Exception when serialization fails
     * @throws Exception 직렬화에 실패한 경우
     */
    public static byte[] write(Message message) throws Exception {
        return MAPPER.writeValueAsBytes(message);
    }

    /**
     * Deserializes JSON bytes to domain message.
     * JSON 바이트를 도메인 메시지로 역직렬화한다.
     *
     * @param bytes UTF-8 JSON bytes
     * @param bytes UTF-8 JSON 바이트
     * @return parsed message
     * @return 파싱된 메시지
     * @throws Exception when parsing fails
     * @throws Exception 파싱에 실패한 경우
     */
    public static Message read(byte[] bytes) throws Exception {
        return MAPPER.readValue(bytes, Message.class);
    }
}
