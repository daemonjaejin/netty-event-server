package com.example.asyncnet;

import com.example.asyncnet.netty.NettyAsyncClient;
import com.example.asyncnet.netty.NettyAsyncServer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NettyEchoTest {
    @Test
    void echo() throws Exception {
        try (NettyAsyncServer server = new NettyAsyncServer(19090, body -> CompletableFuture.completedFuture("ECHO:" + body))) {
            server.start();
            try (NettyAsyncClient client = new NettyAsyncClient("127.0.0.1", 19090)) {
                client.connect();
                String result = client.send("hello", Duration.ofSeconds(2)).toCompletableFuture().get(3, TimeUnit.SECONDS);
                assertEquals("ECHO:hello", result);
            }
        }
    }
}
