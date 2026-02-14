package com.example.asyncnet.api;

import java.util.concurrent.CompletionStage;

/**
 * Business callback invoked when a request payload is received.
 * 요청 페이로드가 수신되었을 때 호출되는 비즈니스 콜백이다.
 *
 * <p>Who: transport layer calls this interface, application provides implementation.</p>
 * <p>주체: 전송 계층이 이 인터페이스를 호출하고 애플리케이션이 구현을 제공한다.</p>
 */
@FunctionalInterface
public interface MessageHandler {
    /**
     * Handles one request payload and returns asynchronous response payload.
     * 하나의 요청 페이로드를 처리하고 비동기 응답 페이로드를 반환한다.
     *
     * @param body decoded request payload
     * @param body 디코딩된 요청 페이로드
     * @return asynchronous response payload
     * @return 비동기 응답 페이로드
     */
    CompletionStage<String> onMessage(String body);
}
