package com.example.asyncnet.api;

/**
 * Asynchronous server abstraction.
 * 비동기 서버 추상화이다.
 *
 * <p>Why: exposes lifecycle contract independent from concrete I/O framework.</p>
 * <p>이유: 구체적인 I/O 프레임워크와 독립된 라이프사이클 계약을 제공한다.</p>
 */
public interface AsyncServer extends AutoCloseable {
    /**
     * Starts listening for inbound connections and requests.
     * 인바운드 연결과 요청 수신을 시작한다.
     *
     * @throws Exception when bootstrap or bind fails
     * @throws Exception 부트스트랩 또는 바인드에 실패한 경우
     */
    void start() throws Exception;

    /**
     * Stops accepting new connections and releases server resources.
     * 새 연결 수락을 중지하고 서버 리소스를 해제한다.
     */
    void stop();

    @Override
    /**
     * Delegates to {@link #stop()} for try-with-resources compatibility.
     * try-with-resources 호환을 위해 {@link #stop()}에 위임한다.
     */
    default void close() {
        stop();
    }
}
