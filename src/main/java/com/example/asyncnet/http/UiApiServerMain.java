package com.example.asyncnet.http;

import com.example.asyncnet.api.AsyncClient;
import com.example.asyncnet.config.TlsConfig;
import com.example.asyncnet.mina.MinaAsyncClient;
import com.example.asyncnet.netty.NettyAsyncClient;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Lightweight HTTP API bridge used by browser UI.
 * 브라우저 UI에서 사용하는 경량 HTTP API 브리지이다.
 *
 * <p>Feature section: UI event -> API -> transport flow</p>
 * <p>기능 섹션: UI 이벤트 -> API -> 전송 계층 흐름</p>
 * <p>1) Browser calls /api/socket/connect|send|disconnect.</p>
 * <p>1) 브라우저가 /api/socket/connect|send|disconnect를 호출한다.</p>
 * <p>2) API delegates to selected async transport (Netty/MINA).</p>
 * <p>2) API가 선택된 비동기 전송(Netty/MINA)에 처리를 위임한다.</p>
 * <p>3) API pushes logs to browser via Server-Sent Events (/api/logs/stream).</p>
 * <p>3) API가 Server-Sent Events(/api/logs/stream)로 로그를 브라우저에 푸시한다.</p>
 *
 * <p>Threading: each HTTP exchange runs on thread pool from {@link HttpServer#setExecutor}.</p>
 * <p>스레딩: 각 HTTP 교환은 {@link HttpServer#setExecutor}로 설정된 스레드 풀에서 실행된다.</p>
 */
public final class UiApiServerMain {
    private static final Duration SEND_TIMEOUT = Duration.ofSeconds(5);
    private static final LogBus LOG_BUS = new LogBus();
    private static final Session SESSION = new Session();

    private UiApiServerMain() {
    }

    /**
     * Starts HTTP API server for browser-based socket testing UI.
     * 브라우저 기반 소켓 테스트 UI를 위한 HTTP API 서버를 시작한다.
     *
     * @param args ignored
     * @param args 사용하지 않음
     * @throws Exception when http server startup fails
     * @throws Exception HTTP 서버 시작에 실패한 경우
     */
    public static void main(String[] args) throws Exception {
        int port = 8080;
        HttpServer server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        // Route registration maps UI actions to transport operations.
        // 라우트 등록은 UI 동작을 전송 계층 연산으로 매핑한다.
        server.createContext("/api/socket/connect", new ConnectHandler());
        server.createContext("/api/socket/disconnect", new DisconnectHandler());
        server.createContext("/api/socket/send", new SendHandler());
        server.createContext("/api/logs/stream", new LogsSseHandler());
        server.start();

        LOG_BUS.publish("INFO", "UI API server started on :8080");
    }

    /**
     * HTTP handler for socket connect requests.
     * 소켓 연결 요청을 처리하는 HTTP 핸들러이다.
     */
    private static final class ConnectHandler implements HttpHandler {
        @Override
        /**
         * Connect API endpoint.
         * Connect API 엔드포인트를 처리한다.
         *
         * @param exchange current HTTP exchange
         * @param exchange 현재 HTTP 교환 컨텍스트
         * @throws IOException when response writing fails
         * @throws IOException 응답 쓰기에 실패한 경우
         */
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                respond(exchange, 405, "Method Not Allowed");
                return;
            }

            String body = readBody(exchange.getRequestBody());
            String transport = jsonString(body, "transport", "netty");
            String host = jsonString(body, "host", "127.0.0.1");
            int port = jsonInt(body, "port", 19090);
            boolean tls = jsonBool(body, "tls", false);
            boolean mtls = jsonBool(body, "mtls", false);

            try {
                // Always close previous client first to keep one active session model.
                // 단일 활성 세션 모델을 유지하기 위해 기존 클라이언트를 먼저 닫는다.
                SESSION.disconnectQuietly();
                TlsConfig tlsConfig = buildTlsConfig(tls, mtls);
                AsyncClient client = createClient(transport, host, port, tlsConfig);
                // connect() is blocking here; failures are reported as HTTP 500 immediately.
                // connect()는 여기서 블로킹이며 실패는 즉시 HTTP 500으로 반환된다.
                client.connect();
                SESSION.set(transport, client);
                LOG_BUS.publish("INFO", "Connected transport=" + transport + " target=" + host + ":" + port +
                        " tls=" + tls + " mtls=" + mtls);
                respondJson(exchange, 200, "{\"status\":\"ok\"}");
            } catch (Exception e) {
                LOG_BUS.publish("ERROR", "Connect failed: " + e.getMessage());
                respond(exchange, 500, "Connect failed: " + e.getMessage());
            }
        }
    }

    /**
     * HTTP handler for socket disconnect requests.
     * 소켓 종료 요청을 처리하는 HTTP 핸들러이다.
     */
    private static final class DisconnectHandler implements HttpHandler {
        @Override
        /**
         * Disconnect API endpoint.
         * Disconnect API 엔드포인트를 처리한다.
         *
         * @param exchange current HTTP exchange
         * @param exchange 현재 HTTP 교환 컨텍스트
         * @throws IOException when response writing fails
         * @throws IOException 응답 쓰기에 실패한 경우
         */
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                respond(exchange, 405, "Method Not Allowed");
                return;
            }

            SESSION.disconnectQuietly();
            LOG_BUS.publish("INFO", "Disconnected");
            respondJson(exchange, 200, "{\"status\":\"ok\"}");
        }
    }

    /**
     * HTTP handler for message send requests.
     * 메시지 전송 요청을 처리하는 HTTP 핸들러이다.
     */
    private static final class SendHandler implements HttpHandler {
        @Override
        /**
         * Send API endpoint.
         * Send API 엔드포인트를 처리한다.
         *
         * @param exchange current HTTP exchange
         * @param exchange 현재 HTTP 교환 컨텍스트
         * @throws IOException when response writing fails
         * @throws IOException 응답 쓰기에 실패한 경우
         */
        public void handle(HttpExchange exchange) throws IOException {
            if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
                respond(exchange, 405, "Method Not Allowed");
                return;
            }

            String body = readBody(exchange.getRequestBody());
            String message = jsonString(body, "message", "");
            if (message.isBlank()) {
                respond(exchange, 400, "message is empty");
                return;
            }

            AsyncClient client = SESSION.client();
            if (client == null) {
                respond(exchange, 400, "not connected");
                return;
            }

            try {
                LOG_BUS.publish("INFO", "SEND: " + message);
                // join() blocks this HTTP worker thread until response/timeout/error.
                // join()은 응답/타임아웃/오류가 올 때까지 현재 HTTP 워커 스레드를 블로킹한다.
                String response = client.send(message, SEND_TIMEOUT).toCompletableFuture().join();
                LOG_BUS.publish("INFO", "RECV: " + response);
                respond(exchange, 200, response);
            } catch (Exception e) {
                LOG_BUS.publish("ERROR", "Send failed: " + e.getMessage());
                respond(exchange, 500, "Send failed: " + e.getMessage());
            }
        }
    }

    /**
     * HTTP handler that streams logs over SSE.
     * SSE로 로그를 스트리밍하는 HTTP 핸들러이다.
     */
    private static final class LogsSseHandler implements HttpHandler {
        @Override
        /**
         * SSE endpoint for real-time UI log streaming.
         * 실시간 UI 로그 스트리밍을 위한 SSE 엔드포인트를 처리한다.
         *
         * @param exchange current HTTP exchange
         * @param exchange 현재 HTTP 교환 컨텍스트
         * @throws IOException when response stream setup fails
         * @throws IOException 응답 스트림 설정에 실패한 경우
         */
        public void handle(HttpExchange exchange) throws IOException {
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                respond(exchange, 405, "Method Not Allowed");
                return;
            }

            Headers headers = exchange.getResponseHeaders();
            headers.set("Content-Type", "text/event-stream");
            headers.set("Cache-Control", "no-cache");
            headers.set("Connection", "keep-alive");
            headers.set("Access-Control-Allow-Origin", "*");

            exchange.sendResponseHeaders(200, 0);
            OutputStream os = exchange.getResponseBody();
            SseClient client = new SseClient(os);
            LOG_BUS.add(client);

            client.sendRaw(": connected\n\n");
            try {
                while (true) {
                    // Keep-alive comment frame prevents some proxies from closing idle SSE connection.
                    // Keep-alive 코멘트 프레임은 일부 프록시가 유휴 SSE 연결을 끊는 것을 방지한다.
                    Thread.sleep(15000L);
                    client.sendRaw(": ping\n\n");
                }
            } catch (Exception ignored) {
                LOG_BUS.remove(client);
                try {
                    os.close();
                } catch (IOException ignored2) {
                    // no-op
                    // 동작 없음
                }
            }
        }
    }

    /**
     * Factory method that selects transport implementation.
     * 전송 구현체를 선택하는 팩토리 메서드이다.
     *
     * @param transport transport name ("netty" or "mina")
     * @param transport 전송 이름("netty" 또는 "mina")
     * @param host target host
     * @param host 대상 호스트
     * @param port target port
     * @param port 대상 포트
     * @param tlsConfig tls config
     * @param tlsConfig TLS 설정
     * @return initialized async client
     * @return 초기화된 비동기 클라이언트
     * @throws Exception when client construction fails
     * @throws Exception 클라이언트 생성에 실패한 경우
     */
    private static AsyncClient createClient(String transport, String host, int port, TlsConfig tlsConfig) throws Exception {
        if ("netty".equalsIgnoreCase(transport)) {
            return new NettyAsyncClient(host, port, tlsConfig);
        }
        if ("mina".equalsIgnoreCase(transport)) {
            return new MinaAsyncClient(host, port, tlsConfig);
        }
        throw new IllegalArgumentException("unknown transport: " + transport);
    }

    /**
     * Builds client-side TLS config from UI toggle values.
     * UI 토글 값으로 클라이언트 TLS 설정을 생성한다.
     *
     * @param tls true when TLS is enabled
     * @param tls TLS 활성화 여부
     * @param mtls true when mutual TLS is enabled
     * @param mtls 상호 TLS 활성화 여부
     * @return tls configuration
     * @return TLS 설정
     */
    private static TlsConfig buildTlsConfig(boolean tls, boolean mtls) {
        if (!tls) {
            return new TlsConfig(TlsConfig.TlsMode.NONE, "", "", "", "");
        }
        TlsConfig.TlsMode mode = mtls ? TlsConfig.TlsMode.MUTUAL : TlsConfig.TlsMode.SERVER_AUTH;
        return new TlsConfig(
                mode,
                "certs/client-keystore.p12",
                "changeit",
                "certs/client-truststore.p12",
                "changeit"
        );
    }

    /**
     * Writes JSON response with content type header.
     * Content-Type 헤더를 포함한 JSON 응답을 기록한다.
     *
     * @param exchange current HTTP exchange
     * @param exchange 현재 HTTP 교환 컨텍스트
     * @param status HTTP status code
     * @param status HTTP 상태 코드
     * @param body body text
     * @param body 응답 본문 텍스트
     * @throws IOException when write fails
     * @throws IOException 쓰기에 실패한 경우
     */
    private static void respondJson(HttpExchange exchange, int status, String body) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        respond(exchange, status, body);
    }

    /**
     * Writes plain response and closes response body stream.
     * 일반 응답을 기록하고 응답 본문 스트림을 닫는다.
     *
     * @param exchange current HTTP exchange
     * @param exchange 현재 HTTP 교환 컨텍스트
     * @param status HTTP status code
     * @param status HTTP 상태 코드
     * @param body body text
     * @param body 응답 본문 텍스트
     * @throws IOException when write fails
     * @throws IOException 쓰기에 실패한 경우
     */
    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    /**
     * Reads entire request body as UTF-8 text.
     * 요청 본문 전체를 UTF-8 텍스트로 읽는다.
     *
     * @param in request body stream
     * @param in 요청 본문 스트림
     * @return body string
     * @return 본문 문자열
     * @throws IOException when read fails
     * @throws IOException 읽기에 실패한 경우
     */
    private static String readBody(InputStream in) throws IOException {
        byte[] bytes = in.readAllBytes();
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /**
     * Extracts string field from small JSON payload using regex.
     * 정규식으로 작은 JSON 페이로드에서 문자열 필드를 추출한다.
     *
     * <p>NOTE: intentionally minimal parser for demo API. Use Jackson in production APIs.</p>
     * <p>참고: 데모 API를 위한 최소 파서이며 운영 API에서는 Jackson 같은 파서를 사용해야 한다.</p>
     *
     * @param json source json text
     * @param json 원본 JSON 텍스트
     * @param key field name
     * @param key 필드 이름
     * @param defaultValue fallback value
     * @param defaultValue 기본값
     * @return extracted value or default
     * @return 추출된 값 또는 기본값
     */
    private static String jsonString(String json, String key, String defaultValue) {
        Pattern p = Pattern.compile("\"" + Pattern.quote(key) + "\"\\s*:\\s*\"([^\"]*)\"");
        Matcher m = p.matcher(Objects.requireNonNullElse(json, ""));
        return m.find() ? m.group(1) : defaultValue;
    }

    /**
     * Extracts integer field from small JSON payload.
     * 작은 JSON 페이로드에서 정수 필드를 추출한다.
     *
     * @param json source json text
     * @param json 원본 JSON 텍스트
     * @param key field name
     * @param key 필드 이름
     * @param defaultValue fallback value
     * @param defaultValue 기본값
     * @return parsed integer or fallback
     * @return 파싱된 정수 또는 기본값
     */
    private static int jsonInt(String json, String key, int defaultValue) {
        Pattern p = Pattern.compile("\"" + Pattern.quote(key) + "\"\\s*:\\s*(\\d+)");
        Matcher m = p.matcher(Objects.requireNonNullElse(json, ""));
        return m.find() ? Integer.parseInt(m.group(1)) : defaultValue;
    }

    /**
     * Extracts boolean field from small JSON payload.
     * 작은 JSON 페이로드에서 불리언 필드를 추출한다.
     *
     * @param json source json text
     * @param json 원본 JSON 텍스트
     * @param key field name
     * @param key 필드 이름
     * @param defaultValue fallback value
     * @param defaultValue 기본값
     * @return parsed boolean or fallback
     * @return 파싱된 불리언 또는 기본값
     */
    private static boolean jsonBool(String json, String key, boolean defaultValue) {
        Pattern p = Pattern.compile("\"" + Pattern.quote(key) + "\"\\s*:\\s*(true|false)");
        Matcher m = p.matcher(Objects.requireNonNullElse(json, ""));
        return m.find() ? Boolean.parseBoolean(m.group(1)) : defaultValue;
    }

    /**
     * Mutable singleton-like session holder for currently connected transport client.
     * 현재 연결된 전송 클라이언트를 보관하는 가변 싱글톤 유사 세션 홀더이다.
     *
     * <p>Synchronization prevents close/set race between concurrent HTTP requests.</p>
     * <p>동기화는 동시에 들어오는 HTTP 요청 사이의 close/set 경쟁 상태를 방지한다.</p>
     */
    private static final class Session {
        private volatile AsyncClient client;
        private volatile String transport;

        /**
         * Stores active transport and client.
         * 현재 활성 전송 타입과 클라이언트를 저장한다.
         *
         * @param transport selected transport
         * @param transport 선택된 전송 타입
         * @param client connected client
         * @param client 연결된 클라이언트
         */
        synchronized void set(String transport, AsyncClient client) {
            this.transport = transport;
            this.client = client;
        }

        /**
         * Returns current client reference.
         * 현재 클라이언트 참조를 반환한다.
         *
         * @return active client or null
         * @return 활성 클라이언트 또는 null
         */
        AsyncClient client() {
            return client;
        }

        /**
         * Closes active client and clears session state.
         * 활성 클라이언트를 닫고 세션 상태를 초기화한다.
         */
        synchronized void disconnectQuietly() {
            if (client != null) {
                try {
                    client.close();
                } catch (Exception ignored) {
                    // no-op
                    // 동작 없음
                }
            }
            client = null;
            transport = null;
        }
    }

    /**
     * In-memory pub/sub bus for SSE log broadcasting.
     * SSE 로그 브로드캐스트를 위한 인메모리 pub/sub 버스이다.
     */
    private static final class LogBus {
        private final List<SseClient> clients = new CopyOnWriteArrayList<>();

        /**
         * Registers SSE client.
         * SSE 클라이언트를 등록한다.
         *
         * @param client sse client
         * @param client SSE 클라이언트
         */
        void add(SseClient client) {
            clients.add(client);
        }

        /**
         * Unregisters SSE client.
         * SSE 클라이언트 등록을 해제한다.
         *
         * @param client sse client
         * @param client SSE 클라이언트
         */
        void remove(SseClient client) {
            clients.remove(client);
        }

        /**
         * Publishes one log event to all connected SSE subscribers.
         * 하나의 로그 이벤트를 연결된 모든 SSE 구독자에게 발행한다.
         *
         * @param level log level
         * @param level 로그 레벨
         * @param message log message
         * @param message 로그 메시지
         */
        void publish(String level, String message) {
            String escaped = message.replace("\\", "\\\\").replace("\"", "\\\"");
            String json = "{\"level\":\"" + level + "\",\"message\":\"" + escaped + "\"}";
            String frame = "data: " + json + "\n\n";
            for (SseClient client : clients) {
                // Remove broken client streams eagerly to avoid repeated write failures.
                // 쓰기 실패가 반복되지 않도록 끊어진 클라이언트 스트림을 즉시 제거한다.
                if (!client.sendRaw(frame)) {
                    clients.remove(client);
                }
            }
            System.out.println("[" + level + "] " + message);
        }
    }

    /**
     * Thin wrapper around response stream used by SSE publisher.
     * SSE 발행기가 사용하는 응답 스트림의 얇은 래퍼이다.
     */
    private static final class SseClient {
        private final OutputStream os;

        /**
         * @param os response output stream
         * @param os 응답 출력 스트림
         */
        SseClient(OutputStream os) {
            this.os = os;
        }

        /**
         * Writes raw SSE frame.
         * 원시 SSE 프레임을 기록한다.
         *
         * @param frame preformatted SSE frame
         * @param frame 미리 포맷된 SSE 프레임
         * @return true on success, false when stream is broken
         * @return 성공 시 true, 스트림이 손상된 경우 false
         */
        synchronized boolean sendRaw(String frame) {
            try {
                os.write(frame.getBytes(StandardCharsets.UTF_8));
                os.flush();
                return true;
            } catch (IOException e) {
                return false;
            }
        }
    }
}
