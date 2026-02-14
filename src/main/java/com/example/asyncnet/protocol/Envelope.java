package com.example.asyncnet.protocol;

/**
 * Lightweight request envelope codec for demo request/response correlation.
 * 데모 요청/응답 상관관계를 위한 경량 요청 봉투 코덱이다.
 *
 * <p>Format: {@code requestId|body}</p>
 * <p>형식: {@code requestId|body}</p>
 * <p>CAUTION: this delimiter-based format is intentionally simple for learning, not for arbitrary binary payloads.</p>
 * <p>주의: 이 구분자 기반 형식은 학습을 위해 단순화된 것이며 임의의 바이너리 페이로드에는 적합하지 않다.</p>
 */
public final class Envelope {
    private Envelope() {}

    /**
     * Encodes a request id and body into a single transport string.
     * 요청 ID와 본문을 단일 전송 문자열로 인코딩한다.
     *
     * @param requestId correlation id
     * @param requestId 상관관계 ID
     * @param body payload body
     * @param body 페이로드 본문
     * @return encoded envelope text
     * @return 인코딩된 봉투 문자열
     */
    public static String encode(String requestId, String body) {
        return requestId + "|" + body;
    }

    /**
     * Decodes an envelope text into parsed components.
     * 봉투 문자열을 파싱된 구성 요소로 디코딩한다.
     *
     * @param message encoded envelope
     * @param message 인코딩된 봉투 문자열
     * @return parsed request id and body
     * @return 파싱된 요청 ID와 본문
     * @throws IllegalArgumentException when delimiter is missing or invalid
     * @throws IllegalArgumentException 구분자가 없거나 유효하지 않은 경우
     */
    public static Parsed decode(String message) {
        int idx = message.indexOf('|');
        if (idx < 1) {
            throw new IllegalArgumentException("Invalid message envelope");
        }
        return new Parsed(message.substring(0, idx), message.substring(idx + 1));
    }

    /**
     * Parsed envelope tuple.
     * 파싱된 봉투 튜플이다.
     *
     * @param requestId correlation id
     * @param requestId 상관관계 ID
     * @param body payload body
     * @param body 페이로드 본문
     */
    public record Parsed(String requestId, String body) {}
}
