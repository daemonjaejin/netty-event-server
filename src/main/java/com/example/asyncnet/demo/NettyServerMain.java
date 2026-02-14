package com.example.asyncnet.demo;

import com.example.asyncnet.config.TlsConfig;
import com.example.asyncnet.netty.NettyAsyncServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * CLI entry point that starts Netty echo server using {@link com.example.asyncnet.netty.NettyAsyncServer}.
 * {@link com.example.asyncnet.netty.NettyAsyncServer}를 사용해 Netty 에코 서버를 시작하는 CLI 엔트리 포인트이다.
 */
public final class NettyServerMain {
    private static final Logger log = LoggerFactory.getLogger(NettyServerMain.class);

    private NettyServerMain() {
    }

    /**
     * Starts server and blocks until timeout or process termination.
     * 서버를 시작하고 타임아웃 또는 프로세스 종료까지 대기한다.
     *
     * @param args [0]=port, [1]=optional auto-stop seconds
     * @param args [0]=포트, [1]=선택적 자동 종료 초
     * @throws Exception when startup fails
     * @throws Exception 시작에 실패한 경우
     */
    public static void main(String[] args) throws Exception {
        int port = DemoConfigUtil.intArg(args, 0, 19090);
        int durationSec = DemoConfigUtil.intArg(args, 1, 0);
        TlsConfig tlsConfig = DemoConfigUtil.tlsFromSystemProperties();

        NettyAsyncServer server = new NettyAsyncServer(port, body ->
                CompletableFuture.completedFuture("ECHO:" + body), tlsConfig);
        server.start();
        log.info("Netty echo server ready on port {}", port);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                // NOTE: close in shutdown hook to release event loops gracefully.
                // 참고: 이벤트루프를 정상 해제하기 위해 shutdown hook에서 close를 호출한다.
                server.stop();
            } catch (Exception e) {
                log.error("Shutdown hook failed", e);
            }
        }));

        if (durationSec > 0) {
            log.info("Server will auto-stop in {} sec", durationSec);
            TimeUnit.SECONDS.sleep(durationSec);
            server.stop();
        } else {
            new CountDownLatch(1).await();
        }
    }
}
