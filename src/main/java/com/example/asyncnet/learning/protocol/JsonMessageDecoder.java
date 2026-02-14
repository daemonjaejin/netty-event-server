package com.example.asyncnet.learning.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToMessageDecoder;

import java.util.List;

/**
 * Netty decoder that converts framed ByteBuf payloads into {@link Message}.
 * 프레이밍된 ByteBuf 페이로드를 {@link Message}로 변환하는 Netty 디코더이다.
 */
public final class JsonMessageDecoder extends MessageToMessageDecoder<ByteBuf> {
    @Override
    /**
     * Decodes one frame.
     * 단일 프레임을 디코딩한다.
     *
     * @param ctx channel context (event-loop thread)
     * @param ctx 채널 컨텍스트(이벤트루프 스레드)
     * @param msg inbound framed buffer
     * @param msg 인바운드 프레이밍 버퍼
     * @param out decoded message output list
     * @param out 디코딩된 메시지 출력 리스트
     * @throws Exception when parsing fails
     * @throws Exception 파싱에 실패한 경우
     */
    protected void decode(ChannelHandlerContext ctx, ByteBuf msg, List<Object> out) throws Exception {
        // MessageToMessageDecoder releases inbound ByteBuf automatically after decode.
        // MessageToMessageDecoder는 decode 이후 인바운드 ByteBuf를 자동으로 해제한다.
        byte[] bytes = ByteBufUtil.getBytes(msg);
        out.add(JsonSupport.read(bytes));
    }
}
