package com.example.asyncnet.learning.client;

import com.example.asyncnet.learning.protocol.JsonMessageDecoder;
import com.example.asyncnet.learning.protocol.JsonMessageEncoder;
import com.example.asyncnet.learning.protocol.Message;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Netty client with reconnect, heartbeat and UI-friendly callbacks.
 * 재연결, 하트비트, UI 친화 콜백을 제공하는 Netty 클라이언트이다.
 *
 * <p>Feature section: reconnect state transition</p>
 * <p>기능 섹션: 재연결 상태 전이</p>
 * <p>Disconnected -> connect() -> Connecting -> Connected</p>
 * <p>Disconnected -> connect() -> Connecting -> Connected</p>
 * <p>Connected -> channelInactive/error -> Disconnected -> (optional) ScheduledReconnect -> Connecting</p>
 * <p>Connected -> channelInactive/error -> Disconnected -> (선택) ScheduledReconnect -> Connecting</p>
 */
public final class NettyLearningClient implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(NettyLearningClient.class);
    private static final int MAX_FRAME_SIZE = 1024 * 1024;
    private static final long BASE_BACKOFF_MS = 500L;
    private static final long MAX_BACKOFF_MS = 8000L;

    private final EventLoopGroup group = new NioEventLoopGroup(1);
    private final Bootstrap bootstrap;
    private final ClientEventListener listener;
    private final AtomicBoolean manualDisconnect = new AtomicBoolean(false);

    private volatile Channel channel;
    private volatile String host;
    private volatile int port;
    private volatile boolean reconnectEnabled;
    private volatile int reconnectAttempts;

    /**
     * Creates learning client and preconfigures pipeline template for each new channel.
     * 학습용 클라이언트를 생성하고 새 채널마다 적용될 파이프라인 템플릿을 미리 구성한다.
     *
     * @param listener callback sink for UI or logger layer
     * @param listener UI 또는 로거 계층으로 전달할 콜백 수신자
     */
    public NettyLearningClient(ClientEventListener listener) {
        this.listener = Objects.requireNonNull(listener, "listener");
        this.bootstrap = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        // Writer idle means no outbound traffic; send heartbeat to keep path warm.
                        // Writer idle은 송신 트래픽이 없음을 의미하며 경로 유지를 위해 하트비트를 보낸다.
                        p.addLast("idleState", new IdleStateHandler(0, 15, 0));
                        // Frame format: [length:int][json bytes].
                        // 프레임 형식은 [길이:int][json 바이트]이다.
                        p.addLast("frameDecoder", new LengthFieldBasedFrameDecoder(MAX_FRAME_SIZE, 0, 4, 0, 4));
                        p.addLast("frameEncoder", new LengthFieldPrepender(4));
                        // Codec split keeps serialization concern isolated from business handlers.
                        // 코덱 분리는 직렬화 관심사를 비즈니스 핸들러와 분리한다.
                        p.addLast("jsonDecoder", new JsonMessageDecoder());
                        p.addLast("jsonEncoder", new JsonMessageEncoder());
                        p.addLast("heartbeatHandler", new ClientHeartbeatHandler());
                        p.addLast("inboundHandler", new ClientInboundHandler());
                    }
                });
    }

    /**
     * Starts asynchronous connect attempt.
     * 비동기 연결 시도를 시작한다.
     *
     * @param host target host
     * @param host 대상 호스트
     * @param port target port
     * @param port 대상 포트
     * @param reconnectEnabled true to schedule reconnect on unexpected disconnect
     * @param reconnectEnabled 예기치 않은 종료 시 재연결을 스케줄링할지 여부
     * @return future completed on first successful connect, failed on first attempt failure
     * @return 첫 연결 성공 시 완료되고 첫 시도 실패 시 실패하는 future
     */
    public CompletableFuture<Void> connect(String host, int port, boolean reconnectEnabled) {
        this.host = host;
        this.port = port;
        this.reconnectEnabled = reconnectEnabled;
        this.manualDisconnect.set(false);
        this.reconnectAttempts = 0;

        CompletableFuture<Void> out = new CompletableFuture<>();
        doConnect(out);
        return out;
    }

    /**
     * @return true when active connected channel exists
     * @return 활성 연결 채널이 존재하면 true
     */
    public boolean isConnected() {
        Channel c = channel;
        return c != null && c.isActive();
    }

    /**
     * Sends user command message.
     * 사용자 명령 메시지를 전송한다.
     *
     * @param payload command payload
     * @param payload 명령 페이로드
     */
    public void sendCommand(String payload) {
        send(Message.command("COMMAND", payload));
    }

    /**
     * Disconnects client intentionally and disables auto-reconnect for this close path.
     * 의도적으로 클라이언트를 종료하며 이 종료 경로에서는 자동 재연결을 비활성화한다.
     */
    public void disconnect() {
        manualDisconnect.set(true);
        Channel c = channel;
        if (c != null) {
            // Listener executes on event-loop after close completes.
            // 리스너는 close 완료 후 이벤트루프에서 실행된다.
            c.close().addListener((ChannelFutureListener) f -> listener.onStateChanged(false));
        } else {
            listener.onStateChanged(false);
        }
    }

    @Override
    /**
     * Releases channel and event-loop resources.
     * 채널과 이벤트루프 리소스를 해제한다.
     */
    public void close() {
        disconnect();
        group.shutdownGracefully();
    }

    /**
     * Executes one connect attempt.
     * 단일 연결 시도를 수행한다.
     *
     * @param connectFuture future for initial connect call
     * @param connectFuture 초기 connect 호출의 결과 future
     */
    private void doConnect(CompletableFuture<Void> connectFuture) {
        ChannelFuture future = bootstrap.connect(host, port);
        future.addListener((ChannelFutureListener) f -> {
            // Callback runs on channel's event-loop thread.
            // 콜백은 채널 이벤트루프 스레드에서 실행된다.
            if (f.isSuccess()) {
                channel = f.channel();
                listener.onStateChanged(true);
                listener.onLog("Connected to " + host + ":" + port);
                connectFuture.complete(null);
                return;
            }

            Throwable cause = f.cause();
            listener.onStateChanged(false);
            listener.onLog("Connect failed: " + cause.getMessage());
            // Initial connect future is completed only once.
            // 초기 연결 future는 한 번만 완료 처리한다.
            if (!connectFuture.isDone()) {
                connectFuture.completeExceptionally(cause);
            }
            if (!manualDisconnect.get() && reconnectEnabled) {
                scheduleReconnect();
            }
        });
    }

    /**
     * Schedules reconnect with bounded exponential backoff.
     * 상한이 있는 지수 백오프로 재연결을 스케줄링한다.
     */
    private void scheduleReconnect() {
        reconnectAttempts++;
        long exponential = BASE_BACKOFF_MS * (1L << Math.min(5, reconnectAttempts - 1));
        long delay = Math.min(MAX_BACKOFF_MS, exponential);
        listener.onLog("Reconnect attempt " + reconnectAttempts + " in " + delay + " ms");
        // Scheduled task runs on Netty event-loop thread.
        // 스케줄된 작업은 Netty 이벤트루프 스레드에서 실행된다.
        group.next().schedule(() -> doConnect(new CompletableFuture<>()), delay, TimeUnit.MILLISECONDS);
    }

    /**
     * Sends one message if currently connected.
     * 현재 연결된 상태에서만 메시지 하나를 전송한다.
     *
     * @param message message to write
     * @param message 기록할 메시지
     */
    private void send(Message message) {
        Channel c = channel;
        if (c == null || !c.isActive()) {
            listener.onLog("Cannot send: not connected");
            return;
        }
        c.writeAndFlush(message).addListener((ChannelFutureListener) future -> {
            // Asynchronous write result callback from event-loop.
            // 비동기 write 결과 콜백은 이벤트루프에서 호출된다.
            if (!future.isSuccess()) {
                listener.onLog("Send failed: " + future.cause().getMessage());
            }
        });
    }

    /**
     * Heartbeat handler that sends PING on writer idle.
     * writer idle 시 PING을 보내는 하트비트 핸들러이다.
     */
    private final class ClientHeartbeatHandler extends io.netty.channel.ChannelDuplexHandler {
        @Override
        /**
         * Receives idle state events emitted by {@link IdleStateHandler}.
         * {@link IdleStateHandler}가 발생시키는 idle 상태 이벤트를 수신한다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @param evt user event
         * @param evt 사용자 이벤트
         * @throws Exception when downstream handler fails
         * @throws Exception 하위 핸들러 호출 중 실패한 경우
         */
        public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
            if (evt instanceof IdleStateEvent idleEvent && idleEvent.state() == IdleState.WRITER_IDLE) {
                ctx.writeAndFlush(Message.command("PING", "heartbeat"));
                listener.onLog("Heartbeat PING sent");
                return;
            }
            super.userEventTriggered(ctx, evt);
        }
    }

    /**
     * Inbound business handler for server responses and lifecycle notifications.
     * 서버 응답과 라이프사이클 알림을 처리하는 인바운드 비즈니스 핸들러이다.
     */
    private final class ClientInboundHandler extends SimpleChannelInboundHandler<Message> {
        @Override
        /**
         * Called when channel becomes inactive.
         * 채널이 비활성 상태가 될 때 호출된다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @throws Exception propagated downstream exception
         * @throws Exception 하위로 전파되는 예외
         */
        public void channelInactive(ChannelHandlerContext ctx) throws Exception {
            listener.onStateChanged(false);
            listener.onLog("Disconnected from server");
            if (!manualDisconnect.get() && reconnectEnabled) {
                scheduleReconnect();
            }
            super.channelInactive(ctx);
        }

        @Override
        /**
         * Handles one inbound application message.
         * 단일 인바운드 애플리케이션 메시지를 처리한다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @param msg decoded message
         * @param msg 디코딩된 메시지
         */
        protected void channelRead0(ChannelHandlerContext ctx, Message msg) {
            // Receiving any response implies link is alive; reset reconnect attempt counter.
            // 응답을 하나라도 수신했다는 것은 링크가 살아있음을 의미하므로 재연결 카운터를 초기화한다.
            reconnectAttempts = 0;
            listener.onMessage(msg);
            listener.onLog("RECV " + msg);
        }

        @Override
        /**
         * Handles unrecoverable pipeline errors.
         * 복구 불가능한 파이프라인 오류를 처리한다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @param cause root cause
         * @param cause 근본 원인
         */
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("Client pipeline error", cause);
            listener.onLog("Pipeline error: " + cause.getMessage());
            ctx.close();
        }
    }
}
