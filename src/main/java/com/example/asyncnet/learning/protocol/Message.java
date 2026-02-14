package com.example.asyncnet.learning.protocol;

import java.time.Instant;

/**
 * Application-level message exchanged by learning Netty client/server.
 * 학습용 Netty 클라이언트/서버 간에 교환되는 애플리케이션 레벨 메시지이다.
 *
 * <p>Fields are intentionally explicit to visualize protocol evolution:</p>
 * <p>프로토콜 진화를 시각화하기 위해 필드를 명시적으로 구성했다:</p>
 * <p>- command: semantic intent (COMMAND, RESPONSE, PING, PONG)</p>
 * <p>- command: 의미적 의도(COMMAND, RESPONSE, PING, PONG)</p>
 * <p>- payload: free-form text payload</p>
 * <p>- payload: 자유 형식 텍스트 페이로드</p>
 * <p>- timestamp: sender-side epoch millis</p>
 * <p>- timestamp: 송신 측 epoch millis</p>
 */
public final class Message {
    private String command;
    private String payload;
    private long timestamp;

    public Message() {
        // For Jackson
        // Jackson 역직렬화를 위한 기본 생성자
    }

    /**
     * @param command message command
     * @param command 메시지 명령
     * @param payload payload text
     * @param payload 페이로드 텍스트
     * @param timestamp epoch millis
     * @param timestamp epoch millis
     */
    public Message(String command, String payload, long timestamp) {
        this.command = command;
        this.payload = payload;
        this.timestamp = timestamp;
    }

    /**
     * Factory helper that stamps current time.
     * 현재 시간을 타임스탬프로 찍어 생성하는 팩토리 헬퍼이다.
     *
     * @param command message command
     * @param command 메시지 명령
     * @param payload payload text
     * @param payload 페이로드 텍스트
     * @return initialized message
     * @return 초기화된 메시지
     */
    public static Message command(String command, String payload) {
        return new Message(command, payload, Instant.now().toEpochMilli());
    }

    /**
     * @return command value
     * @return command 값
     */
    public String getCommand() {
        return command;
    }

    /**
     * @param command command value
     * @param command command 값
     */
    public void setCommand(String command) {
        this.command = command;
    }

    /**
     * @return payload value
     * @return payload 값
     */
    public String getPayload() {
        return payload;
    }

    /**
     * @param payload payload value
     * @param payload payload 값
     */
    public void setPayload(String payload) {
        this.payload = payload;
    }

    /**
     * @return sender timestamp in epoch millis
     * @return 송신 시각(epoch millis)
     */
    public long getTimestamp() {
        return timestamp;
    }

    /**
     * @param timestamp sender timestamp in epoch millis
     * @param timestamp 송신 시각(epoch millis)
     */
    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "Message{" +
                "command='" + command + '\'' +
                ", payload='" + payload + '\'' +
                ", timestamp=" + timestamp +
                '}';
    }
}
