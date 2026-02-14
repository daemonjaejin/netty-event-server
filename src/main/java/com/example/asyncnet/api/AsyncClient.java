package com.example.asyncnet.api;

import com.example.asyncnet.config.RetryPolicy;
import java.time.Duration;
import java.util.concurrent.CompletionStage;

/**
 * Asynchronous request/response client abstraction.
 * 비동기 요청/응답 클라이언트 추상화이다.
 *
 * <p>Why: decouples transport implementation (Netty/MINA) from callers.</p>
 * <p>이유: 호출자 코드와 전송 구현체(Netty/MINA)를 분리하기 위함이다.</p>
 * <p>How: request is sent immediately and completion is delivered through {@link CompletionStage}.</p>
 * <p>동작: 요청은 즉시 전송되고 완료 결과는 {@link CompletionStage}로 전달된다.</p>
 */
public interface AsyncClient extends AutoCloseable {
    /**
     * Establishes an outbound connection to the configured remote endpoint.
     * 구성된 원격 엔드포인트로 아웃바운드 연결을 생성한다.
     *
     * <p>Side effect: allocates I/O resources such as event loops/sockets.</p>
     * <p>부작용: 이벤트 루프/소켓 같은 I/O 리소스를 할당한다.</p>
     *
     * @throws Exception when connection or transport initialization fails
     * @throws Exception 연결 또는 전송 계층 초기화에 실패한 경우
     */
    void connect() throws Exception;

    /**
     * Sends a single request body and asynchronously waits for a correlated response.
     * 단일 요청 본문을 전송하고 상관관계가 있는 응답을 비동기로 기다린다.
     *
     * <p>Input - request payload and timeout budget.</p>
     * <p>입력 - 요청 페이로드와 타임아웃 예산.</p>
     * <p>Output - stage completed with response body or error.</p>
     * <p>출력 - 응답 본문 또는 오류로 완료되는 스테이지.</p>
     *
     * @param body request payload
     * @param body 요청 페이로드
     * @param timeout timeout for this request
     * @param timeout 이 요청의 타임아웃
     * @return asynchronous response stage
     * @return 비동기 응답 스테이지
     */
    CompletionStage<String> send(String body, Duration timeout);

    /**
     * Sends a request with retry policy.
     * 재시도 정책을 적용하여 요청을 전송한다.
     *
     * <p>Retry callback scheduling depends on transport implementation (typically scheduler thread).</p>
     * <p>재시도 콜백 스케줄링은 전송 구현체에 따라 달라지며 보통 스케줄러 스레드에서 수행된다.</p>
     *
     * @param body request payload
     * @param body 요청 페이로드
     * @param timeout per-attempt timeout
     * @param timeout 시도별 타임아웃
     * @param policy retry policy configuration
     * @param policy 재시도 정책 설정
     * @return asynchronous response stage that resolves after success or final failure
     * @return 성공 또는 최종 실패 후 완료되는 비동기 응답 스테이지
     */
    CompletionStage<String> sendWithRetry(String body, Duration timeout, RetryPolicy policy);

    @Override
    /**
     * Releases transport resources and fails pending requests.
     * 전송 리소스를 해제하고 대기 중인 요청을 실패 처리한다.
     */
    void close();
}
