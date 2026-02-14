package com.example.asyncnet.netty;

import com.example.asyncnet.api.AsyncServer;
import com.example.asyncnet.api.MessageHandler;
import com.example.asyncnet.config.TlsConfig;
import com.example.asyncnet.protocol.Envelope;
import com.example.asyncnet.tls.TlsSupport;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import io.netty.handler.ssl.OptionalSslHandler;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.CharsetUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Netty TCP async server implementation.
 * Netty TCP 비동기 서버 구현체이다.
 *
 * <p>Why: demonstrates canonical Netty server bootstrap with explicit pipeline layers.</p>
 * <p>이유: 명시적인 파이프라인 계층을 가진 정석적인 Netty 서버 부트스트랩 구성을 보여준다.</p>
 * <p>Who: uses {@link MessageHandler} for business processing and {@link Envelope} for correlation.</p>
 * <p>협력 객체: 비즈니스 처리는 {@link MessageHandler}, 요청/응답 상관관계는 {@link Envelope}를 사용한다.</p>
 * <p>How: channel pipeline = (optional TLS) -> frame decoder/encoder -> string codec -> business handler.</p>
 * <p>동작 방식: 채널 파이프라인은 (선택적 TLS) -> 프레임 디코더/인코더 -> 문자열 코덱 -> 비즈니스 핸들러 순서로 구성된다.</p>
 * <p>Threading: channel callbacks run on Netty worker event-loop thread assigned to the channel.</p>
 * <p>스레딩: 채널 콜백은 해당 채널에 할당된 Netty 워커 이벤트루프 스레드에서 실행된다.</p>
 */
public class NettyAsyncServer implements AsyncServer {
    private static final Logger log = LoggerFactory.getLogger(NettyAsyncServer.class);

    private final int port;
    private final MessageHandler handler;
    private final SslContext sslContext;

    private EventLoopGroup boss;
    private EventLoopGroup worker;
    private Channel serverChannel;

    /**
     * Creates plain TCP server.
     * 평문 TCP 서버를 생성한다.
     *
     * @param port bind port
     * @param port 바인드 포트
     * @param handler business message handler
     * @param handler 비즈니스 메시지 핸들러
     */
    public NettyAsyncServer(int port, MessageHandler handler) {
        this(port, handler, (SslContext) null);
    }

    /**
     * Creates TLS-enabled server from {@link TlsConfig}.
     * {@link TlsConfig}로 TLS가 활성화된 서버를 생성한다.
     *
     * @param port bind port
     * @param port 바인드 포트
     * @param handler business message handler
     * @param handler 비즈니스 메시지 핸들러
     * @param tlsConfig tls/mTLS config
     * @param tlsConfig TLS/mTLS 설정
     * @throws Exception when ssl context creation fails
     * @throws Exception SSL 컨텍스트 생성에 실패한 경우
     */
    public NettyAsyncServer(int port, MessageHandler handler, TlsConfig tlsConfig) throws Exception {
        this(port, handler, TlsSupport.nettyServerContext(tlsConfig));
    }

    /**
     * Creates server with prebuilt Netty {@link SslContext}.
     * 미리 생성된 Netty {@link SslContext}를 사용해 서버를 생성한다.
     *
     * @param port bind port
     * @param port 바인드 포트
     * @param handler business message handler
     * @param handler 비즈니스 메시지 핸들러
     * @param sslContext optional ssl context, null for plain TCP
     * @param sslContext 선택적 SSL 컨텍스트이며 null이면 평문 TCP를 사용한다
     */
    public NettyAsyncServer(int port, MessageHandler handler, SslContext sslContext) {
        this.port = port;
        this.handler = handler;
        this.sslContext = sslContext;
    }

    /**
     * Boots server and binds to configured port.
     * 서버를 부트스트랩하고 설정된 포트에 바인드한다.
     *
     * <p>Input: configured port/handler/tls context.</p>
     * <p>입력: 설정된 포트/핸들러/TLS 컨텍스트.</p>
     * <p>Output: listening channel stored in {@code serverChannel}.</p>
     * <p>출력: 리스닝 채널이 {@code serverChannel}에 저장된다.</p>
     * <p>Side effect: allocates boss/worker event loops.</p>
     * <p>부작용: boss/worker 이벤트루프를 할당한다.</p>
     *
     * @throws Exception when bootstrap or bind fails
     * @throws Exception 부트스트랩 또는 바인드에 실패한 경우
     */
    @Override
    public void start() throws Exception {
        // Boss accepts connections, worker handles I/O for accepted channels.
        // Boss 이벤트루프는 연결 수락을 담당하고 worker 이벤트루프는 수락된 채널의 I/O를 담당한다.
        boss = new NioEventLoopGroup(1);
        worker = new NioEventLoopGroup();

        serverChannel = new ServerBootstrap()
                .group(boss, worker)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        if (sslContext != null) {
                            /*
                             * OptionalSslHandler auto-detects TLS ClientHello bytes.
                             * OptionalSslHandler는 TLS ClientHello 바이트를 자동 감지한다.
                             * - TLS client: insert SslHandler and continue encrypted.
                             * - TLS 클라이언트: SslHandler를 삽입하고 암호화 통신을 계속한다.
                             * - Plain client: bypass TLS and continue raw TCP.
                             * - 평문 클라이언트: TLS를 우회하고 원시 TCP 통신을 계속한다.
                             * This allows one port to serve both plain and TLS demos.
                             * 이를 통해 하나의 포트로 평문/TLS 데모를 동시에 수용할 수 있다.
                             */
                            ch.pipeline().addLast("optional-ssl", new OptionalSslHandler(sslContext) {
                                @Override
                                protected SslHandler newSslHandler(ChannelHandlerContext context, SslContext sslContext) {
                                    SslHandler sslHandler = super.newSslHandler(context, sslContext);
                                    // Handshake listener runs on channel's event-loop thread.
                                    // 핸드셰이크 리스너는 해당 채널의 이벤트루프 스레드에서 실행된다.
                                    sslHandler.handshakeFuture().addListener(f -> {
                                        if (f.isSuccess()) {
                                            log.info("Netty TLS handshake success: {}", ch.remoteAddress());
                                        } else {
                                            log.error("Netty TLS handshake failed: {}", ch.remoteAddress(), f.cause());
                                        }
                                    });
                                    return sslHandler;
                                }
                            });
                        }
                        /*
                         * Framing is mandatory over TCP stream:
                         * TCP 스트림에서는 프레이밍이 필수이다.
                         * TCP preserves bytes, not message boundaries, so sticky/fragmented packets can happen.
                         * TCP는 메시지 경계가 아닌 바이트만 보존하므로 패킷 붙음/분할이 발생할 수 있다.
                         *
                         * Frame format:
                         * 프레임 형식:
                         * [4-byte length][UTF-8 envelope text]
                         * [4바이트 길이][UTF-8 봉투 문자열]
                         */
                        ch.pipeline().addLast(new LengthFieldBasedFrameDecoder(1024 * 1024, 0, 4, 0, 4));
                        ch.pipeline().addLast(new LengthFieldPrepender(4));
                        ch.pipeline().addLast(new StringDecoder(CharsetUtil.UTF_8));
                        ch.pipeline().addLast(new StringEncoder(CharsetUtil.UTF_8));
                        ch.pipeline().addLast(new SimpleChannelInboundHandler<String>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, String msg) {
                                // Decode app envelope. Bad payload is dropped to protect pipeline.
                                // 애플리케이션 봉투를 디코딩한다. 잘못된 페이로드는 파이프라인 보호를 위해 폐기한다.
                                Envelope.Parsed req;
                                try {
                                    req = Envelope.decode(msg);
                                } catch (Exception e) {
                                    log.warn("Invalid request: {}", e.getMessage());
                                    return;
                                }

                                // Business handler may complete on any thread; write is thread-safe in Netty.
                                // 비즈니스 핸들러 완료는 임의 스레드에서 발생할 수 있으며 Netty write는 스레드 안전하다.
                                handler.onMessage(req.body()).whenComplete((res, ex) -> {
                                    String out = ex == null ? res : "ERR:" + ex.getMessage();
                                    // writeAndFlush sends response immediately to minimize request latency.
                                    // writeAndFlush는 응답을 즉시 전송해 요청 지연을 최소화한다.
                                    ctx.writeAndFlush(Envelope.encode(req.requestId(), out))
                                            .addListener((ChannelFutureListener) f -> {
                                                // Listener runs on event-loop thread after write completion.
                                                // 리스너는 쓰기 완료 후 이벤트루프 스레드에서 실행된다.
                                                if (!f.isSuccess()) {
                                                    log.error("Write failed", f.cause());
                                                }
                                            });
                                });
                            }

                            @Override
                            public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                                // CAUTION: failing fast by closing channel prevents half-broken sessions.
                                // 주의: 채널을 즉시 닫아야 반쯤 깨진 세션 상태를 방지할 수 있다.
                                log.error("Server pipeline error", cause);
                                ctx.close();
                            }
                        });
                    }
                })
                .bind(port)
                .sync()
                .channel();

        log.info("Netty server started on port {}", port);
    }

    /**
     * Stops server and shuts down event loops gracefully.
     * 서버를 중지하고 이벤트루프를 정상 종료한다.
     *
     * <p>Side effect: closes server channel and all child channels.</p>
     * <p>부작용: 서버 채널과 모든 자식 채널을 닫는다.</p>
     */
    @Override
    public void stop() {
        if (serverChannel != null) {
            serverChannel.close().awaitUninterruptibly();
        }
        boolean workerTerminated = true;
        boolean bossTerminated = true;
        if (worker != null) {
            worker.shutdownGracefully().awaitUninterruptibly();
            workerTerminated = worker.isTerminated();
        }
        if (boss != null) {
            boss.shutdownGracefully().awaitUninterruptibly();
            bossTerminated = boss.isTerminated();
        }
        log.info("Netty server stopped. workerTerminated={}, bossTerminated={}", workerTerminated, bossTerminated);
    }
}
