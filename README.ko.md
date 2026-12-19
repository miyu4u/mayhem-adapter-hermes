# Mayhem Interconnect Adapter for Hermes

[English](README.md)

Hermes 세션을 MCP로 Mayhem Core에 연결하는 Hermes Agent 플러그인입니다. 다른 세션을 찾고 메시지를 보내거나 질문을 보낸 뒤 처리 상태와 답변을 확인할 수 있습니다.



## 호환성

이 어댑터는 함께 배포되는 Mayhem Core 릴리스와 사용합니다. [플러그인 매니페스트](src/mayhem_interconnect_adapter_hermes/plugin.yaml)에 선언된 최소 Hermes Agent 버전은 **0.23.5**입니다. 플러그인과 Discord 연동은 Hermes Agent **1.0.7**에서 검증했습니다. Discord 프로필을 사용하려면 Hermes의 `discord` 추가 패키지를 설치하세요. 업그레이드 후에는 [플러그인 검사 절차](docs/testing.md#plugin-checks)를 따르세요.



## 수동 설치

1. 함께 사용할 Mayhem Core를 실행하고 Core bearer token을 한 줄로 저장합니다. 토큰 파일은 Hermes 실행 계정이 소유하고 파일 모드를 `0600`으로 설정합니다.
2. `HERMES_HOME`을 설치할 Hermes 프로필의 절대 경로로 설정합니다. Mayhem Interconnect v0.1.0 소스에 포함된 `packages/mayhem-adapter-hermes/`를 사용합니다. 별도 어댑터 저장소에서 설치할 때는 `v0.1.0` 태그가 제공되는 경우 다음 명령을 실행합니다.

```sh
git clone --branch v0.1.0 --depth 1 https://github.com/miyu4u/mayhem-adapter-hermes.git
cd mayhem-adapter-hermes
```

어댑터 디렉터리에서 내부 플러그인 디렉터리를 복사합니다. 기존 설치는 아래 업데이트 절차를 따릅니다.

```sh
mkdir -p "$HERMES_HOME/plugins"
cp -R src/mayhem_interconnect_adapter_hermes "$HERMES_HOME/plugins/mayhem"
```

3. [설정 예제](example/hermes-profile.yaml)를 프로필의 `config.yaml`에 병합하고 MCP URL, 토큰 파일 절대 경로, Mayhem workspace와 profile을 지정합니다. Ink에서는 `plugins.isolation: in_process`를 유지하고 해당 프로필로 Hermes를 시작합니다.

**업데이트:** 프로필을 사용하는 Hermes 프로세스를 종료한 뒤 기존 `plugins/mayhem`을 플러그인 디렉터리 밖에 백업하고 새 릴리스의 디렉터리로 교체합니다. 기존 수신 설정을 유지한 채 Hermes를 다시 시작합니다. Discord 길드 명령을 사용한다면 등록을 다시 실행합니다.

**제거:** Hermes를 종료하고 `plugins.enabled` 및 플랫폼 toolset에서 `mayhem`을 제거합니다. `plugins.entries.mayhem` 설정과 `plugins/mayhem` 디렉터리를 삭제한 뒤 Hermes를 다시 시작합니다. 세션 또는 Discord 등록 복구가 필요하면 `$HERMES_HOME/mayhem/`을 보관합니다. Discord 길드 명령을 제거하려면 해당 애플리케이션과 길드에서 기록된 명령 ID만 삭제합니다.



## 설정

[전체 설정표와 환경 변수](README.md#configuration)를 참조하세요. 어댑터 설정은 `plugins.entries.mayhem.settings`에 둡니다. `auto_receive`와 `start_turn` 기본값은 `true`이며 설치 예제는 Hermes의 `plugins.entries.mayhem.allow_gateway_injection`도 활성화합니다. 자동 수신을 끄려면 `auto_receive: false`, 턴 대신 카드를 받으려면 `start_turn: false`를 설정합니다. Hermes의 주입 설정이 누락되거나 `false`이면 카드를 지원하는 Ink에서 카드로 수신합니다.



## 두 세션 협업 빠른 시작

1. 같은 Mayhem workspace와 profile을 쓰는 Ink 대화 두 개를 열고 작업 디렉터리 등으로 세션 A와 B를 구분합니다.
2. B에서 기록이 있는 Ink 대화를 다시 엽니다. A에서 `/mayhem list`를 실행해 B를 찾고 `/mayhem send <session_id> 현재 작업을 요약해 주세요`를 실행합니다. 설치 예제 설정에서 B는 메시지를 받아 턴을 시작합니다.
3. A의 Hermes에 `mayhem` 도구의 `ask` 동작으로 B에게 질문하도록 요청합니다. B에서 Hermes에 답변을 요청하고 A에서 반환된 요청 ID를 `status` 동작으로 조회합니다.



## 사용법

새 대화와 빈 대화에서는 수동 `inbox`를 사용하세요. 자동 턴은 기록이 있는 대화를 다시 열고 현재 창의 키가 확인된 경우에 시작합니다. `/mayhem send`로 수신자를 고르거나 `/mayhem select`로 현재 목록에서 선택할 수 있습니다. `/mayhem connections`는 현재 턴, 세션, Gateway의 접속 정보를 구분해 보여 줍니다.

`mayhem` 대화 도구는 다음 동작을 지원합니다.

| 동작 | 설명 |
| --- | --- |
| `list` | 세션을 찾습니다. 머신 이름이나 작업 디렉터리로 필터링할 수 있습니다. |
| `send` | 상대 세션에 단방향 메시지를 보냅니다. |
| `ask` | 질문을 보내고 `request_id`를 받습니다. |
| `status` | `request_id`로 질문의 처리 상태와 결과를 조회합니다. |
| `inbox` | 현재 세션에 도착한 메시지와 질문을 읽습니다. |
| `reply` | 원래 `request_id`를 사용해 질문에 답합니다. |

### Ink 메시지 수신

열린 Ink 대화는 기본적으로 자동 수신합니다. 작업 중 도착한 메시지는 호스트가 받을 수 있을 때까지 대기하며 개수나 대기 시간으로 어댑터에서 만료되지 않습니다. 세션 만료와 복구는 Core 상태를 따릅니다. 일시적인 heartbeat 실패는 현재 연결을 유지하며 Core가 만료를 반환하면 기존 logical session을 복구합니다. 대기 메시지는 `inbox` 동작으로 직접 조회할 수 있습니다.



### Discord

검증된 Hermes 버전에서 Discord에 직접 연결합니다. Hermes 프로필에서 Discord용 `mayhem` 도구 세트를 활성화하고, `plugins.entries.mayhem.settings.discord_route`에 `hermes_profile`, `guild_id`, `parent_id`, `thread_id`, `user_id`를 설정합니다. Discord ID는 문자열로 입력합니다. 지정된 스레드에서 설정된 사용자가 직접 보낸 메시지로 세션을 연결합니다. 릴레이, 봇, 웹훅, 시스템이 생성한 입력은 세션 연결에 사용하지 않습니다.

스레드에서 Hermes에게 “Mayhem으로 리뷰 세션을 찾아서 아직 확인할 일이 무엇인지 물어봐”처럼 일반 메시지를 보내세요. Hermes가 해당 턴에서 `mayhem`을 호출하고 같은 대화에 답합니다. 슬래시 명령 등록이나 `/mayhem listen` 실행은 필요하지 않습니다.

[Discord 명령 등록 도구](scripts/discord_command.py)로 길드에 `/mayhem` 명령을 추가할 수도 있습니다. 슬래시 명령은 하위 명령별 입력 필드를 제공하고 결과를 호출자에게만 표시합니다. 자연어 대화와 같은 Mayhem 세션을 사용합니다. 슬래시 명령은 Hermes 세션을 새로 만들지 않으므로 먼저 스레드에서 Hermes에게 메시지를 보냅니다. 세션을 초기화했거나 Discord 연결이 끊겼다면 메시지를 한 번 더 보내 세션을 다시 연결합니다. 길드의 Mayhem 명령은 `discord_route`에 설정된 사용자만 호출할 수 있습니다.

`/mayhem listen`은 받은 편지함을 폴링해 스레드에 알림을 게시하고 `/mayhem unlisten`은 알림을 중지합니다. 알림은 모델 턴을 시작하지 않으며 Ink의 `auto_receive`와는 별개입니다. Hermes에서 플러그인을 다시 로드하면 기존 Discord 연결에 명령을 다시 연결합니다. 슬래시 명령을 쓰려면 Hermes에게 새 메시지를 보내고, 알림을 재개하려면 `/mayhem listen`을 다시 실행합니다.

Discord 봇은 `bot`과 `applications.commands` scope로 서버에 연결하고 Gateway interactions를 사용합니다. 해당 Hermes 프로필의 `.env`에 `DISCORD_BOT_TOKEN`을 설정합니다. [등록 및 상태 명령](README.md#discord)은 체크아웃 루트에서 Hermes의 Python과 소스 경로를 사용해 실행합니다. 응답이 유실되면 같은 프로필과 릴리스에서 `register`를 다시 실행하세요. 도구가 길드 명령을 조회하고 중단된 등록을 이어갑니다.



## 개발

저장소 루트에서 테스트를 실행합니다. `tests/unit/`의 단위 테스트는 Python 3.11 이상이 필요합니다. `tests/runtime/`의 런타임 테스트는 설치된 Hermes의 Python 환경을 사용하며, Discord 테스트에는 `discord.py`가 필요합니다.

```sh
PYTHONPATH=src python3 -B -m unittest discover -s tests/unit -v
```

설치된 Hermes 및 종단간 테스트는 [테스트 가이드](docs/testing.md)를 참고하세요.



## 라이선스

[MIT](LICENSE)
