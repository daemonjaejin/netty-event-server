package com.example.asyncnet.learning.server;

import com.example.asyncnet.learning.protocol.JsonMessageDecoder;
import com.example.asyncnet.learning.protocol.JsonMessageEncoder;
import com.example.asyncnet.learning.protocol.Message;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Netty TCP server demonstrating pipeline, framing, heartbeat and JSON messages.
 * 파이프라인, 프레이밍, 하트비트, JSON 메시지를 보여주는 Netty TCP 서버이다.
 *
 * <p>Feature section: pipeline responsibility split</p>
 * <p>기능 섹션: 파이프라인 책임 분리</p>
 * <p>idleState -> frame decoder/encoder -> json decoder/encoder -> heartbeat -> business</p>
 * <p>idleState -> frame decoder/encoder -> json decoder/encoder -> heartbeat -> business</p>
 */
public final class NettyLearningServer {
    private static final Logger log = LoggerFactory.getLogger(NettyLearningServer.class);
    private static final int MAX_FRAME_SIZE = 1024 * 1024;
    private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ISO_OFFSET_DATE_TIME;

    private final int port;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    /**
     * @param port server bind port
     * @param port 서버 바인드 포트
     */
    public NettyLearningServer(int port) {
        this.port = port;
    }

    /**
     * Starts server bootstrap and binds listening socket.
     * 서버 부트스트랩을 시작하고 리스닝 소켓에 바인드한다.
     *
     * @throws InterruptedException when bind wait is interrupted
     * @throws InterruptedException 바인드 대기 중 인터럽트가 발생한 경우
     */
    public void start() throws InterruptedException {
        // Accept loop (boss) and I/O loop (worker) are separated for scalability.
        // 확장성을 위해 연결 수락 루프(boss)와 I/O 루프(worker)를 분리한다.
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        // Reader idle closes silent peers to reclaim server resources.
                        // Reader idle 상태의 무응답 피어를 종료해 서버 리소스를 회수한다.
                        p.addLast("idleState", new IdleStateHandler(35, 0, 0));
                        // Frame format: [length:int][json bytes].
                        // 프레임 형식은 [길이:int][json 바이트]이다.
                        p.addLast("frameDecoder", new LengthFieldBasedFrameDecoder(MAX_FRAME_SIZE, 0, 4, 0, 4));
                        p.addLast("frameEncoder", new LengthFieldPrepender(4));
                        p.addLast("jsonDecoder", new JsonMessageDecoder());
                        p.addLast("jsonEncoder", new JsonMessageEncoder());
                        p.addLast("heartbeatHandler", new ServerHeartbeatHandler());
                        p.addLast("businessHandler", new ServerMessageHandler());
                    }
                });

        serverChannel = bootstrap.bind(port).sync().channel();
        log.info("Netty learning server started on port {}", port);
    }

    /**
     * Stops server and shuts down all event loops gracefully.
     * 서버를 중지하고 모든 이벤트루프를 정상 종료한다.
     */
    public void stop() {
        if (serverChannel != null) {
            serverChannel.close().awaitUninterruptibly();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully().awaitUninterruptibly();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully().awaitUninterruptibly();
        }
        log.info("Netty learning server stopped");
    }

    /**
     * Blocks caller thread until server channel is closed.
     * 서버 채널이 닫힐 때까지 호출 스레드를 블로킹한다.
     *
     * @throws InterruptedException when waiting thread is interrupted
     * @throws InterruptedException 대기 스레드가 인터럽트된 경우
     */
    public void blockUntilShutdown() throws InterruptedException {
        if (serverChannel != null) {
            serverChannel.closeFuture().sync();
        }
    }

    /**
     * Heartbeat and idle-connection guard handler.
     * 하트비트 및 유휴 연결 보호 핸들러이다.
     */
    private static final class ServerHeartbeatHandler extends ChannelDuplexHandler {
        @Override
        /**
         * Handles idle timeout events from {@link IdleStateHandler}.
         * {@link IdleStateHandler}가 발생한 유휴 타임아웃 이벤트를 처리한다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @param evt user event
         * @param evt 사용자 이벤트
         * @throws Exception when downstream handler fails
         * @throws Exception 하위 핸들러 호출 중 실패한 경우
         */
        public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
            if (evt instanceof IdleStateEvent idleEvent && idleEvent.state() == IdleState.READER_IDLE) {
                log.warn("Closing idle connection {}", ctx.channel().remoteAddress());
                ctx.close();
                return;
            }
            super.userEventTriggered(ctx, evt);
        }

        @Override
        /**
         * Intercepts heartbeat PING and responds with PONG.
         * 하트비트 PING을 가로채 PONG으로 응답한다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @param msg inbound message
         * @param msg 인바운드 메시지
         * @throws Exception when downstream handler fails
         * @throws Exception 하위 핸들러 호출 중 실패한 경우
         */
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            if (msg instanceof Message incoming && "PING".equalsIgnoreCase(incoming.getCommand())) {
                Message pong = Message.command("PONG", "ok");
                ctx.writeAndFlush(pong).addListener((ChannelFutureListener) f -> {
                    if (!f.isSuccess()) {
                        log.warn("PONG write failed: {}", f.cause().getMessage());
                    }
                });
                return;
            }
            super.channelRead(ctx, msg);
        }
    }

    /**
     * Application message handler.
     * 애플리케이션 메시지 핸들러이다.
     */
    private static final class ServerMessageHandler extends SimpleChannelInboundHandler<Message> {
        @Override
        /**
         * Called when client channel becomes active.
         * 클라이언트 채널이 활성 상태가 될 때 호출된다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @throws Exception downstream exception
         * @throws Exception 하위로 전파되는 예외
         */
        public void channelActive(ChannelHandlerContext ctx) throws Exception {
            log.info("Client connected: {}", ctx.channel().remoteAddress());
            super.channelActive(ctx);
        }

        @Override
        /**
         * Called when client channel becomes inactive.
         * 클라이언트 채널이 비활성 상태가 될 때 호출된다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @throws Exception downstream exception
         * @throws Exception 하위로 전파되는 예외
         */
        public void channelInactive(ChannelHandlerContext ctx) throws Exception {
            log.info("Client disconnected: {}", ctx.channel().remoteAddress());
            super.channelInactive(ctx);
        }

        @Override
        /**
         * Handles one inbound command and writes ACK response.
         * 인바운드 명령 하나를 처리하고 ACK 응답을 기록한다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @param msg inbound command
         * @param msg 인바운드 명령
         */
        protected void channelRead0(ChannelHandlerContext ctx, Message msg) {
            String responsePayload = "ACK(" + msg.getCommand() + ") " + msg.getPayload() +
                    " @ " + TIME_FORMAT.format(Instant.ofEpochMilli(msg.getTimestamp()).atOffset(ZoneOffset.UTC));
            Message response = Message.command("RESPONSE", responsePayload);
            // Flush immediately to make request/response latency visible in learning UI.
            // 학습 UI에서 요청/응답 지연이 보이도록 즉시 flush한다.
            ctx.writeAndFlush(response).addListener((ChannelFutureListener) f -> {
                if (!f.isSuccess()) {
                    log.error("Response write failed", f.cause());
                }
            });
        }

        @Override
        /**
         * Handles unrecoverable channel exceptions.
         * 복구 불가능한 채널 예외를 처리한다.
         *
         * @param ctx channel context
         * @param ctx 채널 컨텍스트
         * @param cause error cause
         * @param cause 오류 원인
         */
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            log.error("Server pipeline error from {}", ctx.channel().remoteAddress(), cause);
            ctx.close();
        }
    }
}
