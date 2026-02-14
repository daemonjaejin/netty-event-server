package com.example.asyncnet.demo;

import com.example.asyncnet.config.TlsConfig;
import com.example.asyncnet.netty.NettyAsyncClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * CLI entry point for one-shot Netty client send/receive demo.
 * 단발성 Netty 클라이언트 송수신 데모를 위한 CLI 엔트리 포인트이다.
 */
public final class NettyClientMain {
    private static final Logger log = LoggerFactory.getLogger(NettyClientMain.class);

    private NettyClientMain() {
    }

    /**
     * Connects to server, sends one message, waits for response, then closes.
     * 서버에 연결해 메시지 하나를 보내고 응답을 기다린 뒤 종료한다.
     *
     * @param args [0]=host, [1]=port, [2]=message
     * @param args [0]=호스트, [1]=포트, [2]=메시지
     * @throws Exception when connect/send/receive fails
     * @throws Exception 연결/전송/수신에 실패한 경우
     */
    public static void main(String[] args) throws Exception {
        String host = DemoConfigUtil.strArg(args, 0, "127.0.0.1");
        int port = DemoConfigUtil.intArg(args, 1, 19090);
        String message = DemoConfigUtil.strArg(args, 2, "hello-netty");
        TlsConfig tlsConfig = DemoConfigUtil.tlsFromSystemProperties();

        try (NettyAsyncClient client = new NettyAsyncClient(host, port, tlsConfig)) {
            client.connect();
            var responseFuture = client.send(message, Duration.ofSeconds(3)).toCompletableFuture();
            // send() is asynchronous; the future may still be incomplete at this point.
            // send()는 비동기이므로 이 시점에 future가 아직 완료되지 않았을 수 있다.
            log.info("Send returned immediately. doneNow={}", responseFuture.isDone());
            String response = responseFuture.get();
            log.info("Netty response={}", response);
        }
    }
}
