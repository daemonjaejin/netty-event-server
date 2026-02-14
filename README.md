# Netty Learning Demo (Bilingual)

# Netty 학습 데모 (영문/한글 병기)

# Production-style Netty async server/client architecture example

## Overview

## 개요

- This project provides runnable Netty server/client/UI examples focused on production-like architecture.
- 이 프로젝트는 실무형 아키텍처에 초점을 둔 실행 가능한 Netty 서버/클라이언트/UI 예제를 제공한다.
- It demonstrates ChannelPipeline, EventLoop, framing, codec separation, heartbeat, reconnect, and TLS/mTLS.
- ChannelPipeline, EventLoop, 프레이밍, 코덱 분리, 하트비트, 재연결, TLS/mTLS를 시연한다.

## Key Components

## 주요 컴포넌트

- `src/main/java/com/example/asyncnet/netty/NettyAsyncServer.java`
- `src/main/java/com/example/asyncnet/netty/NettyAsyncServer.java`
  - Handles connection acceptance, pipeline setup, framing, envelope parsing, and response write.
  - 연결 수락, 파이프라인 구성, 프레이밍, envelope 파싱, 응답 쓰기를 담당한다.

- `src/main/java/com/example/asyncnet/netty/NettyAsyncClient.java`
- `src/main/java/com/example/asyncnet/netty/NettyAsyncClient.java`
  - Handles async connect/send, pending request correlation, timeout, retry, and close lifecycle.
  - 비동기 connect/send, pending 요청 상관관계, 타임아웃, 재시도, 종료 라이프사이클을 담당한다.

- `src/main/java/com/example/asyncnet/http/UiApiServerMain.java`
- `src/main/java/com/example/asyncnet/http/UiApiServerMain.java`
  - Bridges browser UI requests to Netty/MINA clients and streams runtime logs over SSE.
  - 브라우저 UI 요청을 Netty/MINA 클라이언트로 연결하고 SSE로 런타임 로그를 스트리밍한다.

- `src/main/java/com/example/asyncnet/learning/*`
- `src/main/java/com/example/asyncnet/learning/*`
  - Contains educational JSON message demo with Swing UI, heartbeat, and reconnect behavior.
  - Swing UI, 하트비트, 재연결 동작을 포함한 교육용 JSON 메시지 데모를 제공한다.

## Feature Map

## 기능 맵

### 1) Connection Lifecycle

### 1) 연결 라이프사이클

- Server start/stop is implemented in `NettyAsyncServer.start()` and `NettyAsyncServer.stop()`.
- 서버 시작/종료는 `NettyAsyncServer.start()`와 `NettyAsyncServer.stop()`에 구현되어 있다.
- Client connect/close is implemented in `NettyAsyncClient.connect()` and `NettyAsyncClient.close()`.
- 클라이언트 connect/close는 `NettyAsyncClient.connect()`와 `NettyAsyncClient.close()`에 구현되어 있다.
- API-driven connect/disconnect entry points are in `UiApiServerMain.ConnectHandler` and `UiApiServerMain.DisconnectHandler`.
- API 기반 connect/disconnect 진입점은 `UiApiServerMain.ConnectHandler`와 `UiApiServerMain.DisconnectHandler`에 있다.

### 2) Message Framing

### 2) 메시지 프레이밍

- Netty framing uses `LengthFieldBasedFrameDecoder` + `LengthFieldPrepender`.
- Netty 프레이밍은 `LengthFieldBasedFrameDecoder` + `LengthFieldPrepender`를 사용한다.
- Frame format is `[4-byte length][payload bytes]`.
- 프레임 형식은 `[4바이트 길이][페이로드 바이트]`이다.
- Purpose: avoid sticky/fragmented packet ambiguity on TCP stream.
- 목적: TCP 스트림에서 패킷 붙음/분할로 인한 경계 모호성을 제거한다.

### 3) JSON Encoding/Decoding

### 3) JSON 인코딩/디코딩

- Learning codec classes are `JsonMessageEncoder` and `JsonMessageDecoder`.
- 학습용 코덱 클래스는 `JsonMessageEncoder`와 `JsonMessageDecoder`이다.
- Shared serializer utility is `JsonSupport` with Jackson.
- 공용 직렬화 유틸은 Jackson 기반 `JsonSupport`이다.
- Domain message schema is `Message(command, payload, timestamp)`.
- 도메인 메시지 스키마는 `Message(command, payload, timestamp)`이다.

### 4) Heartbeat Handling

### 4) 하트비트 처리

- Client heartbeat trigger: `IdleStateHandler` writer-idle in `NettyLearningClient`.
- 클라이언트 하트비트 트리거: `NettyLearningClient`의 `IdleStateHandler` writer-idle 이벤트.
- Client sends `PING`, server responds `PONG` in `NettyLearningServer.ServerHeartbeatHandler`.
- 클라이언트가 `PING`을 보내고 서버는 `NettyLearningServer.ServerHeartbeatHandler`에서 `PONG`으로 응답한다.
- Reader-idle timeout closes stale connections to reclaim resources.
- reader-idle 타임아웃은 유휴 연결을 종료해 리소스를 회수한다.

### 5) Reconnect Logic

### 5) 재연결 로직

- Implemented in `NettyLearningClient.scheduleReconnect()`.
- `NettyLearningClient.scheduleReconnect()`에 구현되어 있다.
- State transition: Disconnected -> Connecting -> Connected, and reconnect path on unexpected disconnect.
- 상태 전이: Disconnected -> Connecting -> Connected, 예기치 않은 종료 시 재연결 경로로 전이한다.
- Backoff uses bounded exponential delay.
- 백오프는 상한이 있는 지수 지연을 사용한다.

### 6) UI Event -> Netty Flow

### 6) UI 이벤트 -> Netty 흐름

- Swing handlers (`onConnect`, `onSend`, `onDisconnect`) call client APIs.
- Swing 핸들러(`onConnect`, `onSend`, `onDisconnect`)가 클라이언트 API를 호출한다.
- Netty callbacks arrive on I/O threads and are dispatched to EDT via `SwingUtilities.invokeLater`.
- Netty 콜백은 I/O 스레드에서 도착하며 `SwingUtilities.invokeLater`로 EDT에 디스패치된다.
- This prevents unsafe cross-thread UI mutation.
- 이를 통해 스레드 간 UI 변경으로 인한 불안정성을 방지한다.

## Protocol Notes

## 프로토콜 노트

- Envelope mode (`Envelope`): `requestId|body`.
- Envelope 모드(`Envelope`): `requestId|body`.
- JSON mode (`learning/protocol/Message`):
- JSON 모드(`learning/protocol/Message`):

```json
{
  "command": "COMMAND",
  "payload": "hello",
  "timestamp": 1760000000000
}
```

## Run (Maven)

## 실행 방법 (Maven)

1. Build project.
1. 프로젝트를 빌드한다.

```bash
mvn -q -DskipTests compile
```

2. Start Netty server demo.
3. Netty 서버 데모를 시작한다.

```bash
mvn -q exec:java -Dexec.mainClass=com.example.asyncnet.demo.NettyServerMain
```

3. Start UI API bridge.
4. UI API 브리지를 시작한다.

```bash
mvn -q exec:java -Dexec.mainClass=com.example.asyncnet.http.UiApiServerMain
```

4. Start frontend UI (`asyncnet-ui`) and open browser.
5. 프론트 UI(`asyncnet-ui`)를 실행하고 브라우저를 연다.

```bash
cd asyncnet-ui
npm run dev -- --host 0.0.0.0 --port 5173
```

5. Open `http://localhost:5173`.
6. `http://localhost:5173`을 연다.

## TLS/mTLS Notes

## TLS/mTLS 참고

- `tls=true, mtls=false` means server-auth TLS.
- `tls=true, mtls=false`는 서버 인증 TLS를 의미한다.
- `tls=true, mtls=true` means mutual TLS and requires client certificate.
- `tls=true, mtls=true`는 상호 TLS를 의미하며 클라이언트 인증서가 필요하다.
- Server TLS mode is controlled by `-Dtls.mode=NONE|SERVER_AUTH|MUTUAL`.
- 서버 TLS 모드는 `-Dtls.mode=NONE|SERVER_AUTH|MUTUAL`로 제어한다.

## CAUTION

## 주의

- This repository contains intentionally simple demo parsing in some API parts.
- 이 저장소에는 일부 API 구간에서 의도적으로 단순화된 데모 파싱이 포함되어 있다.
- For production services, use strict JSON parsing/validation and stronger error contracts.
- 운영 서비스에서는 엄격한 JSON 파싱/검증과 더 강한 오류 계약을 사용해야 한다.
