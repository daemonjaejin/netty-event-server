package com.example.asyncnet.netty;

import com.example.asyncnet.api.AsyncClient;
import com.example.asyncnet.config.RetryPolicy;
import com.example.asyncnet.config.TlsConfig;
import com.example.asyncnet.protocol.Envelope;
import com.example.asyncnet.tls.TlsSupport;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.CharsetUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Netty async client implementation with request correlation and retry support.
 * 요청 상관관계 및 재시도를 지원하는 Netty 비동기 클라이언트 구현체이다.
 *
 * <p>How: each request gets UUID requestId and pending future in map; inbound response completes mapped future.</p>
 * <p>동작: 각 요청은 UUID requestId와 pending future를 매핑하고 수신 응답이 해당 future를 완료한다.</p>
 * <p>Threading: Netty callbacks run on channel event-loop thread; timeout/retry uses separate scheduler thread.</p>
 * <p>스레딩: Netty 콜백은 채널 이벤트루프 스레드에서 실행되고 타임아웃/재시도는 별도 스케줄러 스레드를 사용한다.</p>
 */
public class NettyAsyncClient implements AsyncClient {
    private static final Logger log = LoggerFactory.getLogger(NettyAsyncClient.class);

    private final String host;
    private final int port;
    private final SslContext sslContext;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, CompletableFuture<String>> pending = new ConcurrentHashMap<>();

    private EventLoopGroup group;
    private Channel channel;

    /**
     * Creates plain TCP client.
     * 평문 TCP 클라이언트를 생성한다.
     *
     * @param host server host
     * @param host 서버 호스트
     * @param port server port
     * @param port 서버 포트
     */
    public NettyAsyncClient(String host, int port) {
        this(host, port, (SslContext) null);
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
    public NettyAsyncClient(String host, int port, TlsConfig tlsConfig) throws Exception {
        this(host, port, TlsSupport.nettyClientContext(tlsConfig));
    }

    /**
     * Creates client with prebuilt ssl context.
     * 미리 생성된 SSL 컨텍스트로 클라이언트를 생성한다.
     *
     * @param host server host
     * @param host 서버 호스트
     * @param port server port
     * @param port 서버 포트
     * @param sslContext optional ssl context, null for plain TCP
     * @param sslContext 선택적 SSL 컨텍스트이며 null이면 평문 TCP를 사용한다
     */
    public NettyAsyncClient(String host, int port, SslContext sslContext) {
        this.host = host;
        this.port = port;
        this.sslContext = sslContext;
    }

    /**
     * Connects to remote server and initializes channel pipeline.
     * 원격 서버에 연결하고 채널 파이프라인을 초기화한다.
     *
     * <p>CAUTION: when TLS is enabled, this method waits for handshake completion before reporting success.</p>
     * <p>주의: TLS가 활성화된 경우 이 메서드는 핸드셰이크 완료까지 대기한 뒤 성공을 반환한다.</p>
     *
     * @throws Exception when connect or handshake fails
     * @throws Exception 연결 또는 핸드셰이크에 실패한 경우
     */
    @Override
    public void connect() throws Exception {
        // If TLS is used, guard against "TCP connected but TLS failed later" false-positive state.
        // TLS 사용 시 "TCP는 연결됐지만 TLS는 나중에 실패"하는 오탐 성공 상태를 방지한다.
        CompletableFuture<Void> tlsHandshakeFuture = sslContext == null ? null : new CompletableFuture<>();
        group = new NioEventLoopGroup(1);
        channel = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        if (sslContext != null) {
                            SslHandler sslHandler = sslContext.newHandler(ch.alloc(), host, port);
                            ch.pipeline().addLast("ssl", sslHandler);
                            // Runs on event-loop when TLS handshake completes/fails.
                            // TLS 핸드셰이크 완료/실패 콜백은 이벤트루프 스레드에서 실행된다.
                            sslHandler.handshakeFuture().addListener(f -> {
                                if (f.isSuccess()) {
                                    log.info("Netty TLS handshake success: {}:{}", host, port);
                                    tlsHandshakeFuture.complete(null);
                                } else {
                                    log.error("Netty TLS handshake failed: {}:{}", host, port, f.cause());
                                    tlsHandshakeFuture.completeExceptionally(f.cause());
                                    // Close channel because encrypted session is unusable after handshake failure.
                                    // 핸드셰이크 실패 후 암호화 세션은 사용할 수 없으므로 채널을 닫는다.
                                    ch.close();
                                }
                            });
                        }
                        // Same frame format as server: [length:int][utf8-envelope].
                        // 서버와 동일한 프레임 형식([길이:int][utf8-envelope])을 사용한다.
                        ch.pipeline().addLast(new LengthFieldBasedFrameDecoder(1024 * 1024, 0, 4, 0, 4));
                        ch.pipeline().addLast(new LengthFieldPrepender(4));
                        ch.pipeline().addLast(new StringDecoder(CharsetUtil.UTF_8));
                        ch.pipeline().addLast(new StringEncoder(CharsetUtil.UTF_8));
                        ch.pipeline().addLast(new SimpleChannelInboundHandler<String>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, String msg) {
                                Envelope.Parsed parsed;
                                try {
                                    parsed = Envelope.decode(msg);
                                } catch (Exception e) {
                                    // Drop malformed payload instead of poisoning pending map.
                                    // 잘못된 페이로드는 pending 맵 오염을 막기 위해 폐기한다.
                                    log.warn("Dropped malformed response: {}", e.getMessage());
                                    return;
                                }

                                // Correlate response back to original request future.
                                // 응답을 원래 요청 future와 상관관계 매핑하여 완료한다.
                                CompletableFuture<String> future = pending.remove(parsed.requestId());
                                if (future != null) {
                                    future.complete(parsed.body());
                                }
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                // Closing channel ensures all next sends fail fast with clear state.
                                // 채널을 닫아 이후 send가 명확한 상태로 즉시 실패하도록 보장한다.
                                log.error("Client pipeline error", cause);
                                ctx.close();
                            }
                        });
                    }
                })
                .connect(host, port)
                .sync()
                .channel();

        if (tlsHandshakeFuture != null) {
            try {
                // NOTE: bounded wait to avoid indefinite connect hang on TLS negotiation problems.
                // 참고: TLS 협상 문제로 connect가 무기한 대기하지 않도록 제한 시간 대기를 사용한다.
                tlsHandshakeFuture.get(10, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                throw new IllegalStateException("TLS handshake failed", cause);
            }
        }

        log.info("Netty client connected to {}:{}", host, port);
    }

    /**
     * Sends one request and returns asynchronous response stage.
     * 단일 요청을 전송하고 비동기 응답 스테이지를 반환한다.
     *
     * <p>Input->process->output:</p>
     * <p>입력->처리->출력:</p>
     * <p>1) create requestId + pending future</p>
     * <p>1) requestId와 pending future를 생성한다.</p>
     * <p>2) write/flush encoded envelope</p>
     * <p>2) 인코딩된 envelope를 write/flush 한다.</p>
     * <p>3) complete by inbound response or timeout</p>
     * <p>3) 수신 응답 또는 타임아웃으로 완료한다.</p>
     *
     * @param body request payload
     * @param body 요청 페이로드
     * @param timeout request timeout
     * @param timeout 요청 타임아웃
     * @return response future
     * @return 응답 future
     */
    @Override
    public CompletionStage<String> send(String body, Duration timeout) {
        if (channel == null || !channel.isActive()) {
            return CompletableFuture.failedFuture(new IllegalStateException("channel is not connected"));
        }
        String requestId = UUID.randomUUID().toString();
        CompletableFuture<String> out = new CompletableFuture<>();
        pending.put(requestId, out);

        // writeAndFlush callback runs asynchronously on channel event-loop.
        // writeAndFlush 콜백은 채널 이벤트루프에서 비동기로 실행된다.
        channel.writeAndFlush(Envelope.encode(requestId, body)).addListener((ChannelFutureListener) f -> {
            if (!f.isSuccess()) {
                CompletableFuture<String> removed = pending.remove(requestId);
                if (removed != null) {
                    removed.completeExceptionally(f.cause());
                }
            }
        });

        // Timeout task runs on scheduler thread; removes future only if still pending.
        // 타임아웃 작업은 스케줄러 스레드에서 실행되며 아직 pending인 경우에만 future를 제거한다.
        scheduler.schedule(() -> {
            CompletableFuture<String> removed = pending.remove(requestId);
            if (removed != null) {
                removed.completeExceptionally(new TimeoutException("request timeout"));
            }
        }, timeout.toMillis(), TimeUnit.MILLISECONDS);

        return out;
    }

    /**
     * Sends request with retry policy.
     * 재시도 정책을 적용해 요청을 전송한다.
     *
     * @param body request payload
     * @param body 요청 페이로드
     * @param timeout per-attempt timeout
     * @param timeout 시도별 타임아웃
     * @param policy retry policy
     * @param policy 재시도 정책
     * @return stage completed with success or final error
     * @return 성공 또는 최종 오류로 완료되는 스테이지
     */
    @Override
    public CompletionStage<String> sendWithRetry(String body, Duration timeout, RetryPolicy policy) {
        CompletableFuture<String> out = new CompletableFuture<>();
        doAttempt(body, timeout, policy, 1, out);
        return out;
    }

    /**
     * Internal retry state machine.
     * 내부 재시도 상태 머신이다.
     *
     * <p>State transition:</p>
     * <p>상태 전이:</p>
     * <p>Attempting -> (success) Completed</p>
     * <p>Attempting -> (성공) Completed</p>
     * <p>Attempting -> (failure & attempts left) ScheduledRetry -> Attempting</p>
     * <p>Attempting -> (실패 및 시도 여유 있음) ScheduledRetry -> Attempting</p>
     * <p>Attempting -> (failure & max reached) Failed</p>
     * <p>Attempting -> (실패 및 최대 시도 도달) Failed</p>
     *
     * @param body request payload
     * @param body 요청 페이로드
     * @param timeout per-attempt timeout
     * @param timeout 시도별 타임아웃
     * @param policy retry policy
     * @param policy 재시도 정책
     * @param attempt current 1-based attempt index
     * @param attempt 현재 1부터 시작하는 시도 인덱스
     * @param out final result future
     * @param out 최종 결과 future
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
     * Closes channel/event-loop and fails pending requests.
     * 채널/이벤트루프를 닫고 대기 요청을 실패 처리한다.
     */
    @Override
    public void close() {
        // CAUTION: explicitly fail pending futures to avoid caller-side hangs.
        // 주의: 호출 측 무한 대기를 방지하기 위해 pending future를 명시적으로 실패 처리한다.
        pending.values().forEach(f -> f.completeExceptionally(new CancellationException("client closing")));
        pending.clear();
        scheduler.shutdownNow();

        boolean groupTerminated = true;
        if (channel != null) {
            channel.close().awaitUninterruptibly();
        }
        if (group != null) {
            group.shutdownGracefully().awaitUninterruptibly();
            groupTerminated = group.isTerminated();
        }
        log.info("Netty client closed. eventLoopTerminated={}", groupTerminated);
    }
}
