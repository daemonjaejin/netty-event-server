package com.example.asyncnet;

import com.example.asyncnet.mina.MinaAsyncClient;
import com.example.asyncnet.mina.MinaAsyncServer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MinaEchoTest {
    @Test
    void echo() throws Exception {
        try (MinaAsyncServer server = new MinaAsyncServer(19091, body -> CompletableFuture.completedFuture("ECHO:" + body))) {
            server.start();
            try (MinaAsyncClient client = new MinaAsyncClient("127.0.0.1", 19091)) {
                client.connect();
                String result = client.send("hello", Duration.ofSeconds(2)).toCompletableFuture().get(3, TimeUnit.SECONDS);
                assertEquals("ECHO:hello", result);
            }
        }
    }
}
