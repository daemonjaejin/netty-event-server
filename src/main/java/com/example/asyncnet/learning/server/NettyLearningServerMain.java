package com.example.asyncnet.learning.server;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point for the Netty learning server.
 * Netty 학습용 서버의 엔트리 포인트이다.
 */
public final class NettyLearningServerMain {
    private static final Logger log = LoggerFactory.getLogger(NettyLearningServerMain.class);

    private NettyLearningServerMain() {
    }

    /**
     * Starts learning server and blocks foreground thread until shutdown.
     * 학습용 서버를 시작하고 종료될 때까지 포그라운드 스레드를 블로킹한다.
     *
     * @param args optional [0]=port
     * @param args 선택 인자 [0]=포트
     * @throws Exception when startup fails
     * @throws Exception 시작에 실패한 경우
     */
    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 19090;
        NettyLearningServer server = new NettyLearningServer(port);

        // Ensures graceful shutdown when process receives Ctrl+C.
        // 프로세스가 Ctrl+C를 받을 때 정상 종료를 보장한다.
        Runtime.getRuntime().addShutdownHook(new Thread(server::stop));
        server.start();
        log.info("Press Ctrl+C to stop server");
        server.blockUntilShutdown();
    }
}
