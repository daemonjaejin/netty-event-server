package com.example.asyncnet.mina;

import org.apache.mina.core.buffer.IoBuffer;
import org.apache.mina.core.session.IoSession;
import org.apache.mina.filter.codec.CumulativeProtocolDecoder;
import org.apache.mina.filter.codec.ProtocolCodecFactory;
import org.apache.mina.filter.codec.ProtocolDecoder;
import org.apache.mina.filter.codec.ProtocolDecoderOutput;
import org.apache.mina.filter.codec.ProtocolEncoder;
import org.apache.mina.filter.codec.ProtocolEncoderAdapter;
import org.apache.mina.filter.codec.ProtocolEncoderOutput;

import java.nio.charset.StandardCharsets;

/**
 * MINA protocol codec that applies 4-byte length-prefixed framing for UTF-8 text messages.
 * UTF-8 텍스트 메시지에 4바이트 길이 프리픽스 프레이밍을 적용하는 MINA 프로토콜 코덱이다.
 *
 * <p>Why: TCP is stream-based; framing reconstructs original message boundaries.</p>
 * <p>이유: TCP는 스트림 기반이므로 프레이밍으로 원래 메시지 경계를 복원해야 한다.</p>
 */
public class LengthPrefixedCodecFactory implements ProtocolCodecFactory {
    private final int maxFrameLength;

    /**
     * @param maxFrameLength maximum accepted payload size in bytes
     * @param maxFrameLength 허용되는 최대 페이로드 크기(바이트)
     */
    public LengthPrefixedCodecFactory(int maxFrameLength) {
        this.maxFrameLength = maxFrameLength;
    }

    /**
     * Returns encoder that writes [length:int][payload] format.
     * [length:int][payload] 형식으로 기록하는 인코더를 반환한다.
     *
     * @param session current MINA session
     * @param session 현재 MINA 세션
     * @return protocol encoder
     * @return 프로토콜 인코더
     */
    @Override
    public ProtocolEncoder getEncoder(IoSession session) {
        return new ProtocolEncoderAdapter() {
            /**
             * Encodes text message to framed IoBuffer.
             * 텍스트 메시지를 프레이밍된 IoBuffer로 인코딩한다.
             *
             * @param session current session
             * @param session 현재 세션
             * @param message outbound message
             * @param message 아웃바운드 메시지
             * @param out MINA encoder output
             * @param out MINA 인코더 출력
             */
            @Override
            public void encode(IoSession session, Object message, ProtocolEncoderOutput out) {
                byte[] bytes = message.toString().getBytes(StandardCharsets.UTF_8);
                IoBuffer buffer = IoBuffer.allocate(4 + bytes.length);
                buffer.putInt(bytes.length);
                buffer.put(bytes);
                buffer.flip();
                out.write(buffer);
            }
        };
    }

    /**
     * Returns cumulative decoder that handles sticky/fragmented packets.
     * 붙은 패킷/분할 패킷을 처리하는 누적 디코더를 반환한다.
     *
     * @param session current MINA session
     * @param session 현재 MINA 세션
     * @return protocol decoder
     * @return 프로토콜 디코더
     */
    @Override
    public ProtocolDecoder getDecoder(IoSession session) {
        return new CumulativeProtocolDecoder() {
            /**
             * Decodes one or more complete frames from inbound stream buffer.
             * 인바운드 스트림 버퍼에서 하나 이상의 완전한 프레임을 디코딩한다.
             *
             * @param session current session
             * @param session 현재 세션
             * @param in cumulative inbound buffer
             * @param in 누적 인바운드 버퍼
             * @param out decoded object output
             * @param out 디코딩 객체 출력
             * @return true when more data may be decodable in current buffer
             * @return 현재 버퍼에서 추가 디코딩 가능성이 있으면 true
             */
            @Override
            protected boolean doDecode(IoSession session, IoBuffer in, ProtocolDecoderOutput out) {
                if (in.remaining() < 4) {
                    return false;
                }

                // mark/reset preserves stream position when full frame has not arrived yet.
                // mark/reset은 전체 프레임이 아직 도착하지 않았을 때 스트림 위치를 보존한다.
                in.mark();
                int length = in.getInt();
                if (length < 0 || length > maxFrameLength) {
                    throw new IllegalArgumentException("invalid frame length: " + length);
                }

                if (in.remaining() < length) {
                    in.reset();
                    return false;
                }

                byte[] payload = new byte[length];
                in.get(payload);
                out.write(new String(payload, StandardCharsets.UTF_8));
                return in.remaining() > 0;
            }
        };
    }
}
