---
title: Spring Framework의 SessionDisconnectEvent는 왜 중복 발행 오픈소스 기여
date: 2026-12-28 15:00:00 +0900
categories: [Open Source, Spring Framework]
tags: [java, spring, websocket, stomp, opensource]
mermaid: true
media_subpath: /assets/img/posts/spring-websocket/
---
## 1. 문제 발견
이 문제를 발견한건 2025년이었다
당시 회사에서 알림과 로그인 시간제어를 위해 WebSocket과 STOMP를 사용하고 있었고 웹소켓 세션과 JWT를 ConcurrentHashMap 기반의 Key-Value 저장소를 구현했고  
**SessionDisconnectEvent**를 수신하여 저장소를 정리하기 위해 공식 문서를 읽던 중 하나의 문구에 꽂혀서 찾아보게 되었다.  
26년 12월 28일 Spring 7.1.1 버전 기준으로 아직 공식문서에도 나와있는 내용이다

![Spring 공식 문서](spring-docs.png)
_[Spring Framework 공식 문서](https://docs.spring.io/spring-framework/reference/web/websocket/stomp/application-context-events.html)_

해당 문서에 Disconnect 이벤트가 세션당 여러 번 발생할 수 있고 멱등한 처리를 해야한다고 적혀있다.

동일 세션에 이벤트가 100번이 와도 사실 
ConcurrentHashMap.remove()만 호출 하는 구조라 문제 될 건 없었지만 그 당시에 왜 이 문구에 꽂혔는지는 모르겠다  
왜 그런지 궁금해졌고 처음으로 Spring Framework를 clone해서 뒤져보기 시작했다

## 2. WebSocket과 STOMP
이벤트 중복 발행이 되는 원인을 이해하기위해 WebSocket과 STOMP의 차이를 알아야했다

**WebSocket**은 클라이언트-서버 간 양방향 통신을 지원하는 프로토콜이다  
**STOMP**는 메세지 전송, 구독, 라우팅 등에 필요한 규칙을 정의한 메세징 프로토콜이다

WebSocket만 사용할 경우 메세지 형식이나 구독, 라우팅 등등 처리를 개발자가 직접 정의하고 구현해야 하지만 STOMP를 함께 사용하면 표준화된 메세지 규칙에 따라 구현할 수 있어서 편리하다

> Spring에서는 WebSocket의 서브프로토콜로 STOMP를 지원하며  
> SessionDisconnectEvent는 STOMP Session이 종료될 때 발행되는 이벤트이다

### 2.1 두 세션의 관리 방식
그러면 WebSocket Session과 STOMP Session은 뭐가 다른것인가  
Spring은 두 개의 Handler가 역할을 나눠 Session을 관리한다

**SubProtocolWebSocketHandler** - WebSocket 연결을 관리하고 메세지 처리는 SubProtocolHandler에 위임한다

**StompSubProtocolHandler** - STOMP 메세지를 처리하고 STOMP Session 정보를 관리한다

두 핸들러는 동일한 WebSocket Session ID를 Key로 사용하며 각자의 Map으로 관리한다

```java
// SubProtocolWebSocketHandler
private final Map<String, WebSocketSessionHolder> sessions = new ConcurrentHashMap<>();

// StompSubProtocolHandler
private final Map<String, BufferingStompDecoder> decoders = new ConcurrentHashMap<>();
private final Map<String, SessionInfo> sessions = new ConcurrentHashMap<>();
```

WebSocket이 연결되면 `SubProtocolWebSocketHandler`가 세션을 저장하고 `afterSessionStarted()`를 호출한다

이때 STOMP Decoder가 생성되고 `SessionInfo`는 클라이언트의 `CONNECT`프레임을 받았을 때 생성된다

연결이 종료될 때는 `SubProtocolWebSocketHandler`의 `clearSession()`이 자신의 세션을 제거한 뒤 `StompSubProtocolHandler`의 `afterSessionEnded()`를 호출한다  
`SessionDisconnectEvent`는 바로 해당 메서드에서 발행한다  

즉 `SessionDisconnectEvent`가 중복 발행되는건 `afterSessionEnded()`가 여러번 호출될 수 있다는 것이다

```mermaid
sequenceDiagram
    participant C as Client
    participant W as SubProtocolWebSocketHandler
    participant S as StompSubProtocolHandler

    C->>W: WebSocket 연결
    Note over W: sessions에 저장
    W->>S: afterSessionStarted()
    Note over S: decoders에 저장

    C->>W: CONNECT 프레임
    W->>S: handleMessageFromClient()
    Note over S: SessionInfo 생성

    C->>W: WebSocket 연결 종료
    Note over W: clearSession(): sessions에서 제거
    W->>S: afterSessionEnded()
    Note over S: SessionDisconnectEvent 발행<br/>DISCONNECT 메시지 전송<br/>decoders, SessionInfo 제거
```

## 3. 왜 중복 발행될까
2.1에서 본 것처럼 `SessionDisconnectEvent`는 `afterSessionEnded()`에서 발행된다

그러면 이 메서드는 언제 중복으로 호출될 수 있나

다음은 `clearSession()`의 코드이다

```java
private void clearSession(WebSocketSession session, CloseStatus closeStatus) throws Exception {
    if (logger.isDebugEnabled()) {
       logger.debug("Clearing session " + session.getId());
    }
    if (this.sessions.remove(session.getId()) != null) {
       this.stats.decrementSessionCount(session);
    }
    findProtocolHandler(session).afterSessionEnded(session, closeStatus, this.clientInboundChannel);
}
```
세션 카운트 감소는 `sessions.remove()`가 성공했을 때만 실행된다  
하지만 `afterSessionEnded()`는 if 블록 밖에 있어서 이미 제거된 세션이어도 호출된다  
따라서 `clearSession()`이 중복 실행되면 `SessionDisconnectEvent`도 중복 발행된다  

### 3.1 clearSession()이 두 번 실행되는 경우

클라이언트가 메세지를 수신하지 못해 전송 시간 제한을 초과하거나 버퍼 크기 제한을 넘으면 `SessionLimitExceededException`이 발생한다

```java
public void handleMessage(Message<?> message) throws MessagingException {
...
  catch (SessionLimitExceededException ex) {
      try {
         // ...
         this.stats.incrementLimitExceededCount();
         clearSession(session, ex.getStatus()); // clear first, session may be unresponsive
         session.close(ex.getStatus());
      }
      catch (Exception secondException) {
         logger.debug("Failure while closing session " + sessionId + ".", secondException);
      }
  }
...
}
```
해당 세션을 `clearSession()`으로 먼저 정리한 뒤 `session.close()`로 실제 연결을 끊는다

여기까지만 보면 문제는 없지만 `session.close()`로 연결이 끊기면 `afterConnectionClosed()`가 호출된다는 점이다
> afterConnectionClosed()는 연결이 끊기면 호출되는 콜백이다

```java
@Override
public void afterConnectionClosed(WebSocketSession session, CloseStatus closeStatus) throws Exception {
  clearSession(session, closeStatus);
}
```
`afterConnectionClosed()`에서도 `clearSession()`을 호출하는것을 볼 수 있다

정상 종료시에는 `clearSession()`이 `afterConnectionClosed()`를 통해 한번만 호출되니 문제가 없지만
`SessionLimitExceededException`발생 시 `clearSession()`이 먼저 호출되고 `afterConnectionClosed()`가 다시 한번 호출되어 `SessionDisconnectEvent`가 중복 발행 된다

## 4. 수정과 테스트
먼저 테스트 두가지를 추가했다
- `sessionEndedOnceWhenConnectionClosedTwice`: `afterConnectionClosed()`를 두 번 호출해도 한 번만 종료된다
- `sessionEndedOnceWhenSessionLimitExceeded`: 제한 초과 후 연결이 닫혀도 한 번만 종료된다

추가한 테스트는 수정 전 코드에서 모두 실패한다

수정은 간단했다 `clearSession()`내부의 `afterSessionEnded()`호출을 if 블록 안으로 옮겼다
```java
private void clearSession(WebSocketSession session, CloseStatus closeStatus) throws Exception {
  if (logger.isDebugEnabled()) {
    logger.debug("Clearing session " + session.getId());
  }
  if (this.sessions.remove(session.getId()) != null) {
    this.stats.decrementSessionCount(session);
    findProtocolHandler(session).afterSessionEnded(session, closeStatus, this.clientInboundChannel);
  }
}
```
이제 실제로 세션이 제거된 경우에만 `afterSessionEnded()`가 호출된다

### 4.1 다른 대안
`SessionLimitExceededException` catch 블록에서 `clearSession()`호출을 제거하는 방식도 생각해보았지만  
이 순서는 2014년도에 [ffac748f](https://github.com/spring-projects/spring-framework/commit/ffac748f1c57c95d46acdb58f483a351906a694b)에서 의도적으로
응답 없는 세션은 `close()`가 스레드를 blocking 할 수 있기 때문에 연결을 끊기 전 먼저 정리하도록 한 것이다
`clearSession()`을 제거하면 `close()`가 끝날 때까지 정리가 밀리기 때문에 제외했다

또 다른 대안이 있을 수도 있지만 지금 수정도 꽤나 괜찮다고 생각되어 이대로 진행하였다

## 5. 마치며
공식 문서의 "세션당 여러 번 발행될 수 있다"는 문장에 꽂혀서 의도치 않게 좋은 경험을 했다  
원래 오픈소스에 관심은 있었지만 심리적인 벽이 있었다  
억지로 기여할 부분을 찾아서 기여하는건 마음에 들지도 않았고 

AI가 없었다면 계속해서 그 벽에 막혀 엄두도 못 냈을 것 같다  
좋은 도구이면서 한편으론 좌절감이 드는건 어쩔수 없는 것 같다  

첫 오픈소스 기여를 큰 프로젝트에 시도해 볼 수 있어서 좋았다  
이번 기여를 시작으로 좀 더 오픈소스 생태계에 녹아들고 싶다

작성 시점 기준으로 [PR #37953](https://github.com/spring-projects/spring-framework/pull/37953)은 아직 리뷰를 기다리고 있다  
될 지는 모르겠지만 통과해서 컨트리뷰터 목록에 내 이름이 올라갔으면 좋겠다
