package com.example.asyncnet.learning.client;

import com.example.asyncnet.learning.protocol.Message;

/**
 * Callback contract consumed by UI layer.
 * UI 계층에서 사용하는 콜백 계약이다.
 *
 * <p>Threading note: callbacks are invoked from Netty I/O threads unless caller dispatches explicitly.</p>
 * <p>스레딩 참고: 호출 측이 명시적으로 디스패치하지 않으면 콜백은 Netty I/O 스레드에서 호출된다.</p>
 */
public interface ClientEventListener {
    /**
     * Called when transport connectivity changes.
     * 전송 연결 상태가 바뀔 때 호출된다.
     *
     * @param connected true when active channel exists
     * @param connected 활성 채널이 존재하면 true
     */
    void onStateChanged(boolean connected);

    /**
     * Called for human-readable runtime logs.
     * 사람이 읽을 수 있는 런타임 로그 전달 시 호출된다.
     *
     * @param logLine log message
     * @param logLine 로그 메시지
     */
    void onLog(String logLine);

    /**
     * Called when an application message is received.
     * 애플리케이션 메시지를 수신했을 때 호출된다.
     *
     * @param message decoded inbound message
     * @param message 디코딩된 인바운드 메시지
     */
    void onMessage(Message message);
}
