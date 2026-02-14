package com.example.asyncnet.mina;

import com.example.asyncnet.api.AsyncServer;
import com.example.asyncnet.api.MessageHandler;
import com.example.asyncnet.config.TlsConfig;
import com.example.asyncnet.protocol.Envelope;
import com.example.asyncnet.tls.TlsSupport;
import org.apache.mina.core.service.IoHandlerAdapter;
import org.apache.mina.core.session.IoSession;
import org.apache.mina.core.write.WriteToClosedSessionException;
import org.apache.mina.filter.codec.ProtocolCodecFilter;
import org.apache.mina.filter.ssl.SslFilter;
import org.apache.mina.transport.socket.nio.NioSocketAcceptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.net.InetSocketAddress;

/**
 * MINA-based async server implementation.
 * MINA 기반 비동기 서버 구현체이다.
 *
 * <p>This exists for framework comparison with Netty while sharing same envelope protocol.</p>
 * <p>동일한 envelope 프로토콜을 공유하면서 Netty와 프레임워크를 비교하기 위해 제공된다.</p>
 */
public class MinaAsyncServer implements AsyncServer {
    private static final Logger log = LoggerFactory.getLogger(MinaAsyncServer.class);

    private final int port;
    private final MessageHandler handler;
    private final SSLContext sslContext;
    private final boolean needClientAuth;

    private NioSocketAcceptor acceptor;

    /**
     * Creates plain TCP server.
     * 평문 TCP 서버를 생성한다.
     *
     * @param port bind port
     * @param port 바인드 포트
     * @param handler business handler
     * @param handler 비즈니스 핸들러
     */
    public MinaAsyncServer(int port, MessageHandler handler) {
        this(port, handler, null, false);
    }

    /**
     * Creates TLS-enabled server from config.
     * 설정 기반 TLS 활성 서버를 생성한다.
     *
     * @param port bind port
     * @param port 바인드 포트
     * @param handler business handler
     * @param handler 비즈니스 핸들러
     * @param tlsConfig tls/mTLS config
     * @param tlsConfig TLS/mTLS 설정
     * @throws Exception when ssl context creation fails
     * @throws Exception SSL 컨텍스트 생성 실패 시
     */
    public MinaAsyncServer(int port, MessageHandler handler, TlsConfig tlsConfig) throws Exception {
        this(port, handler, TlsSupport.jdkSslContext(tlsConfig, true), tlsConfig.mode() == TlsConfig.TlsMode.MUTUAL);
    }

    /**
     * Creates server with prebuilt JDK SSL context.
     * 미리 생성된 JDK SSL 컨텍스트로 서버를 생성한다.
     *
     * @param port bind port
     * @param port 바인드 포트
     * @param handler business handler
     * @param handler 비즈니스 핸들러
     * @param sslContext optional ssl context
     * @param sslContext 선택적 SSL 컨텍스트
     * @param needClientAuth true for mTLS
     * @param needClientAuth mTLS 필요 시 true
     */
    public MinaAsyncServer(int port, MessageHandler handler, SSLContext sslContext, boolean needClientAuth) {
        this.port = port;
        this.handler = handler;
        this.sslContext = sslContext;
        this.needClientAuth = needClientAuth;
    }

    /**
     * Starts MINA acceptor and binds listening socket.
     * MINA acceptor를 시작하고 리스닝 소켓에 바인드한다.
     *
     * @throws Exception when bind or filter initialization fails
     * @throws Exception 바인드 또는 필터 초기화 실패 시
     */
    @Override
    public void start() throws Exception {
        acceptor = new NioSocketAcceptor();
        if (sslContext != null) {
            SslFilter sslFilter = new SslFilter(sslContext);
            sslFilter.setNeedClientAuth(needClientAuth);
            acceptor.getFilterChain().addLast("ssl", sslFilter);
        }
        acceptor.getFilterChain().addLast("codec", new ProtocolCodecFilter(new LengthPrefixedCodecFactory(1024 * 1024)));
        acceptor.setHandler(new IoHandlerAdapter() {
            /**
             * Called when session is opened.
             * 세션이 열릴 때 호출된다.
             */
            @Override
            public void sessionOpened(IoSession session) {
                if (sslContext != null) {
                    log.info("MINA TLS session opened: {}", session.getRemoteAddress());
                }
            }

            /**
             * Handles one decoded message.
             * 디코딩된 메시지 한 건을 처리한다.
             *
             * <p>Business completion callback may run asynchronously.</p>
             * <p>비즈니스 완료 콜백은 비동기로 실행될 수 있다.</p>
             */
            @Override
            public void messageReceived(IoSession session, Object message) {
                Envelope.Parsed req;
                try {
                    req = Envelope.decode(message.toString());
                } catch (Exception e) {
                    log.warn("Invalid request: {}", e.getMessage());
                    return;
                }

                handler.onMessage(req.body()).whenComplete((res, ex) -> {
                    String out = ex == null ? res : "ERR:" + ex.getMessage();
                    session.write(Envelope.encode(req.requestId(), out));
                });
            }

            /**
             * Handles pipeline-level exception.
             * 파이프라인 수준 예외를 처리한다.
             */
            @Override
            public void exceptionCaught(IoSession session, Throwable cause) {
                if (cause instanceof WriteToClosedSessionException) {
                    // Close/write race during shutdown is expected and safe to ignore at debug level.
                    // 종료 시점 close/write 경합은 예상 가능한 상황이며 debug 레벨에서 무시해도 안전하다.
                    log.debug("MINA server ignored close-race write exception: {}", cause.toString());
                    return;
                }
                log.error("MINA server pipeline error", cause);
                session.closeNow();
            }
        });
        acceptor.bind(new InetSocketAddress(port));
        log.info("MINA server started on port {}", port);
    }

    /**
     * Stops acceptor and releases all managed sessions.
     * acceptor를 중지하고 관리 중인 모든 세션을 해제한다.
     */
    @Override
    public void stop() {
        if (acceptor != null) {
            int sessions = acceptor.getManagedSessionCount();
            acceptor.dispose();
            log.info("MINA server stopped. managedSessionsBeforeDispose={}", sessions);
        }
    }
}
