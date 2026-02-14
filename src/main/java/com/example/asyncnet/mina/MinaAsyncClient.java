package com.example.asyncnet.mina;

import com.example.asyncnet.api.AsyncClient;
import com.example.asyncnet.config.RetryPolicy;
import com.example.asyncnet.config.TlsConfig;
import com.example.asyncnet.protocol.Envelope;
import com.example.asyncnet.tls.TlsSupport;
import org.apache.mina.core.future.ConnectFuture;
import org.apache.mina.core.service.IoHandlerAdapter;
import org.apache.mina.core.session.IoSession;
import org.apache.mina.core.write.WriteToClosedSessionException;
import org.apache.mina.filter.codec.ProtocolCodecFilter;
import org.apache.mina.filter.ssl.SslFilter;
import org.apache.mina.transport.socket.nio.NioSocketConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * MINA-based async client implementation with request correlation and retry support.
 * 요청 상관관계와 재시도를 지원하는 MINA 기반 비동기 클라이언트 구현체이다.
 */
public class MinaAsyncClient implements AsyncClient {
    private static final Logger log = LoggerFactory.getLogger(MinaAsyncClient.class);

    private final String host;
    private final int port;
    private final SSLContext sslContext;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, CompletableFuture<String>> pending = new ConcurrentHashMap<>();

    private NioSocketConnector connector;
    private IoSession session;

    /**
     * Creates plain TCP client.
     * 평문 TCP 클라이언트를 생성한다.
     *
     * @param host server host
     * @param host 서버 호스트
     * @param port server port
     * @param port 서버 포트
     */
    public MinaAsyncClient(String host, int port) {
        this(host, port, (SSLContext) null);
    }

    /**
     * Creates TLS-enabled client from config.
     * 설정 기반 TLS 활성 클라이언트를 생성한다.
     *
     * @param host server host
     * @param host 서버 호스트
     * @param port server port
     * @param port 서버 포트
     * @param tlsConfig tls/mTLS config
     * @param tlsConfig TLS/mTLS 설정
     * @throws Exception when ssl context creation fails
     * @throws Exception SSL 컨텍스트 생성에 실패한 경우
     */
    public MinaAsyncClient(String host, int port, TlsConfig tlsConfig) throws Exception {
        this(host, port, TlsSupport.jdkSslContext(tlsConfig, false));
    }

    /**
     * Creates client with prebuilt JDK SSL context.
     * 미리 생성된 JDK SSL 컨텍스트로 클라이언트를 생성한다.
     *
     * @param host server host
     * @param host 서버 호스트
     * @param port server port
     * @param port 서버 포트
     * @param sslContext optional ssl context
     * @param sslContext 선택적 SSL 컨텍스트
     */
    public MinaAsyncClient(String host, int port, SSLContext sslContext) {
        this.host = host;
        this.port = port;
        this.sslContext = sslContext;
    }

    /**
     * Connects to server and initializes filters/handler chain.
     * 서버에 연결하고 필터/핸들러 체인을 초기화한다.
     */
    @Override
    public void connect() {
        connector = new NioSocketConnector();
        if (sslContext != null) {
            SslFilter sslFilter = new SslFilter(sslContext);
            connector.getFilterChain().addLast("ssl", sslFilter);
        }
        connector.getFilterChain().addLast("codec", new ProtocolCodecFilter(new LengthPrefixedCodecFactory(1024 * 1024)));
        connector.setHandler(new IoHandlerAdapter() {
            /**
             * Called when MINA session is opened.
             * MINA 세션이 열릴 때 호출된다.
             */
            @Override
            public void sessionOpened(IoSession session) {
                if (sslContext != null) {
                    log.info("MINA TLS session opened: {}:{}", host, port);
                }
            }

            /**
             * Completes matching pending request by requestId.
             * requestId로 매칭되는 pending 요청을 완료한다.
             */
            @Override
            public void messageReceived(IoSession session, Object message) {
                Envelope.Parsed parsed;
                try {
                    parsed = Envelope.decode(message.toString());
                } catch (Exception e) {
                    log.warn("Dropped malformed response: {}", e.getMessage());
                    return;
                }

                CompletableFuture<String> future = pending.remove(parsed.requestId());
                if (future != null) {
                    future.complete(parsed.body());
                }
            }

            /**
             * Handles client-side pipeline exception.
             * 클라이언트 파이프라인 예외를 처리한다.
             */
            @Override
            public void exceptionCaught(IoSession session, Throwable cause) {
                if (cause instanceof WriteToClosedSessionException) {
                    log.debug("MINA client ignored close-race write exception: {}", cause.toString());
                    return;
                }
                log.error("MINA client pipeline error", cause);
                session.closeNow();
            }
        });

        ConnectFuture future = connector.connect(new InetSocketAddress(host, port));
        future.awaitUninterruptibly();
        session = future.getSession();
        log.info("MINA client connected to {}:{}", host, port);
    }

    /**
     * Sends one request and returns asynchronous response stage.
     * 요청 하나를 전송하고 비동기 응답 스테이지를 반환한다.
     *
     * @param body request payload
     * @param body 요청 페이로드
     * @param timeout timeout budget
     * @param timeout 타임아웃 예산
     * @return response stage
     * @return 응답 스테이지
     */
    @Override
    public CompletionStage<String> send(String body, Duration timeout) {
        if (session == null || !session.isConnected()) {
            return CompletableFuture.failedFuture(new IllegalStateException("session is not connected"));
        }
        String requestId = UUID.randomUUID().toString();
        CompletableFuture<String> out = new CompletableFuture<>();
        pending.put(requestId, out);

        session.write(Envelope.encode(requestId, body));
        // Timeout task runs on scheduler thread and fails request when response never arrives.
        // 타임아웃 작업은 스케줄러 스레드에서 실행되며 응답이 없으면 요청을 실패 처리한다.
        scheduler.schedule(() -> {
            CompletableFuture<String> removed = pending.remove(requestId);
            if (removed != null) {
                removed.completeExceptionally(new TimeoutException("request timeout"));
            }
        }, timeout.toMillis(), TimeUnit.MILLISECONDS);

        return out;
    }

    /**
     * Sends with retry policy.
     * 재시도 정책으로 전송한다.
     *
     * @param body request payload
     * @param body 요청 페이로드
     * @param timeout per-attempt timeout
     * @param timeout 시도별 타임아웃
     * @param policy retry policy
     * @param policy 재시도 정책
     * @return completion stage
     * @return 완료 스테이지
     */
    @Override
    public CompletionStage<String> sendWithRetry(String body, Duration timeout, RetryPolicy policy) {
        CompletableFuture<String> out = new CompletableFuture<>();
        doAttempt(body, timeout, policy, 1, out);
        return out;
    }

    /**
     * Internal retry loop.
     * 내부 재시도 루프이다.
     *
     * @param body payload
     * @param body 페이로드
     * @param timeout timeout budget
     * @param timeout 타임아웃 예산
     * @param policy retry policy
     * @param policy 재시도 정책
     * @param attempt current attempt
     * @param attempt 현재 시도 횟수
     * @param out final future
     * @param out 최종 future
     */
    private void doAttempt(String body, Duration timeout, RetryPolicy policy, int attempt,
                           CompletableFuture<String> out) {
        send(body, timeout).whenComplete((res, err) -> {
            if (err == null) {
                out.complete(res);
                return;
            }

            if (attempt >= policy.maxAttempts()) {
                out.completeExceptionally(err);
                return;
            }

            Duration backoff = policy.backoffForAttempt(attempt);
            log.warn("Attempt {} failed. Retrying in {} ms", attempt, backoff.toMillis());
            scheduler.schedule(() -> doAttempt(body, timeout, policy, attempt + 1, out),
                    backoff.toMillis(), TimeUnit.MILLISECONDS);
        });
    }

    /**
     * Closes session/connector and fails pending requests.
     * 세션/커넥터를 닫고 대기 중 요청을 실패 처리한다.
     */
    @Override
    public void close() {
        pending.values().forEach(f -> f.completeExceptionally(new CancellationException("client closing")));
        pending.clear();
        scheduler.shutdownNow();

        boolean sessionClosed = true;
        if (session != null) {
            session.closeNow();
            sessionClosed = session.isClosing();
        }
        boolean connectorDisposed = true;
        if (connector != null) {
            connector.dispose();
            connectorDisposed = connector.isDisposing() || connector.isDisposed();
        }
        log.info("MINA client closed. sessionClosing={}, connectorDisposed={}", sessionClosed, connectorDisposed);
    }
}
