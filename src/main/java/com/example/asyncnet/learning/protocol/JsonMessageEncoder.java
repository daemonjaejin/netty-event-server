package com.example.asyncnet.learning.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

/**
 * Netty encoder that converts {@link Message} to JSON bytes.
 * {@link Message}를 JSON 바이트로 변환하는 Netty 인코더이다.
 */
public final class JsonMessageEncoder extends MessageToByteEncoder<Message> {
    @Override
    /**
     * Encodes one message to outbound byte buffer.
     * 단일 메시지를 아웃바운드 바이트 버퍼로 인코딩한다.
     *
     * @param ctx channel context (event-loop thread)
     * @param ctx 채널 컨텍스트(이벤트루프 스레드)
     * @param msg domain message
     * @param msg 도메인 메시지
     * @param out outbound byte buffer
     * @param out 아웃바운드 바이트 버퍼
     * @throws Exception when serialization fails
     * @throws Exception 직렬화에 실패한 경우
     */
    protected void encode(ChannelHandlerContext ctx, Message msg, ByteBuf out) throws Exception {
        out.writeBytes(JsonSupport.write(msg));
    }
}
