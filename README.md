# SOOP direct HLS

PC SOOP 플레이어를 모바일 앱 CDN의 HLS로 재생하는 패치 서버.
영상과 플레이어 JS는 브라우저가 SOOP에서 직접 받고, 서버는 패치 로더와 비로그인 모바일 인증 요청만 처리한다. 채팅·방송 입장 제어는 기존 플레이어를 사용한다.

- `main`: direct HLS 구현
- `iss-proxy`: 기존 ISS/WebSocket 중계 구현 (`9705ff9`에서 보존)

## 서버 실행

```sh
cargo run --release
```

`0.0.0.0:3000`으로 수신한다. 하나의 서버를 여러 클라이언트가 함께 사용할 수 있으며, 각 클라이언트에는 Redirector만 설정하면 된다.

HTTPS 리버스 프록시를 사용할 때는 `X-Forwarded-Proto`에 원래 요청의 스킴을 전달해야 한다. 이 헤더는 신뢰할 수 있는 프록시에서만 설정하도록 한다.

Redirector에서 `LivePlayer.js` 요청만 패치 서버로 보낸다.

| 설정 | 값 |
|---|---|
| Description | `SOOP direct HLS` |
| Example URL | `https://static.sooplive.com/build/liveplayer-core/dist/LivePlayer.js?_=202610201100` |
| Pattern type | Regular Expression |
| Include pattern | `^https://static\.sooplive\.(?:com|co\.kr)/build/liveplayer-core/dist/LivePlayer\.js(\?.*)?$` |
| Exclude pattern | `#soop_direct$` |
| Redirect to | `https://patch.example.com/LivePlayer.js$1` |
| Process matches | No Processing |
| Show advanced options → Applies to | Script만 선택 |

`patch.example.com`은 실제 패치 서버 주소로 바꾼다. `$1`은 버전 쿼리 문자열을 유지한다. Exclude pattern은 로더가 불러오는 원본 `LivePlayer.js`가 다시 리다이렉트되지 않게 한다. 기존 SOOP/아프리카 플레이어 리다이렉트 규칙은 꺼서 중복 적용을 피하고, 저장 후 SOOP 방송 페이지를 강력 새로고침한다.

로더는 `document.write`로 원본 `LivePlayer.js`(`#soop_direct` 추가)와 패치 코드를 차례로 실행한다. 프래그먼트는 HTTP 요청에 포함되지 않으므로 SOOP에는 원래 URL 그대로 요청된다. 원본과 webpack 추가 JS는 SOOP CDN에서 직접 받는다.

패치 서버는 SOOP 출처에만 CORS를 허용한다.

## 동작

1. 로더가 원본 `LivePlayer.js`를 실행한 뒤 로컬 Agent 진입, P2P HLS SDK 선택, CMAF LLH Playback API를 비활성화한다.
2. 방송을 열 때 `POST /api/watch`로 방송 ID·번호를 전달한다.
3. 서버가 Android 앱 User-Agent로 모바일 시청 API를 호출해 CDN 종류와 화질별 HLS 인증키를 반환한다. 인증 응답은 캐시하지 않는다.
4. 브라우저가 스트림 매니저에서 모바일 CDN URL을 배정받고 직접 HLS를 재생한다.

자동 화질용 master 인증키와 기존 플레이어의 화질 선택기를 사용한다. 화질 변경, 방송 이동, 정지 후 재개 시 기존 플레이어의 수명주기를 유지한다. 타임시프트 등 다른 플레이어의 URL 로더는 교체하지 않는다.

### 여러 클라이언트

- 서버가 공유하는 상태는 HTTP 연결 풀뿐이다. 현재 방송·화질·재생 상태는 각 브라우저에 별도로 존재한다.
- 모바일 인증은 요청마다 처리하고 응답에 `Cache-Control: no-store`를 적용한다. 한 클라이언트의 방송 이동이나 종료가 다른 클라이언트의 재생을 종료하지 않는다.
- 영상 재생목록과 세그먼트는 각 클라이언트가 SOOP CDN에 직접 요청한다. 서버가 시청자별 영상 스트림을 중계하지 않는다.


공개·비로그인 방송만 지원한다. 성인·구독 전용·유료 방송과 비밀번호 방송을 우회하지 않으며, 사용자 로그인 쿠키를 인증 서버에 전달하지 않는다. HLS 재생은 기존 ISS 저지연 모드보다 지연이 커질 수 있다.

SOOP 번들의 webpack 모듈 계약이 바뀌거나 원본 `LivePlayer.js`를 불러오지 못하면 `LivePlayer` 생성을 실패 처리한다. 원본 P2P 코드로 자동 복귀하지 않는다.

## 빌드

```sh
just build
```

Linux musl 실행 파일을 `target/x86_64-unknown-linux-musl/release/soop`에 생성한다.
