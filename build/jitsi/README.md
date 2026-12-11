# Локальная проверка Jitsi

Запускайте из корня streamapi. Рядом должен лежать checkout jitsi-meet с модулем mod_streamapi_events.lua. Нужны Docker Compose v2 с поддержкой !override, Git, OpenSSL, Go 1.27.4 или новее и доступ к образам ghcr.io/jitsi. Для ручных gRPC-проверок установите `grpcurl` и добавьте его в `PATH`. Для проверки всех действий используется профиль `JITSI_PERMISSIONS=1`, который требует соседние репозитории Jicofo и JVB, JDK 21 или новее, Maven и unzip. Скрипт использует закреплённый релиз docker-jitsi-meet и создаёт конфигурацию, сертификат и секреты в отдельном каталоге LAB. Предполагаются свободные порты 8443, 10000/udp, 19090, 19080 и порты вспомогательных сервисов из Compose.

```bash
go test -mod=vendor ./...
export LAB="${TMPDIR:-/tmp}/streamapi-jitsi-$UID"
export JITSI_PERMISSIONS=1
./build/jitsi/local.sh up
./build/jitsi/local.sh ps
curl -f http://127.0.0.1:19080/ready/events/stream
```

Откройте https://meet.localhost:8443/demo в двух профилях браузера, подтвердите локальный сертификат и войдите в конференцию. У первого включите микрофон и камеру. В консоли браузера каждого участника выполните:

```js
const conference = APP.store.getState()['features/base/conference'].conference;
console.log(conference.getMeetingUniqueId(), conference.myUserId());
```

Подставьте идентификаторы первого участника. Тестовый RoutesService разрешает только записанный в файл текущий запуск и указанный UUID активации. Порт фикстуры доступен внутри Docker-сети. Контейнеры запускают веб-клиент из закреплённого образа и загружают модуль Prosody из соседнего checkout. Для проверки с реальным Plugin Manager замените plugin_manager.address в конфигурации сервиса и используйте его активацию и секрет.

```bash
export CALL='<meetingId>'
export ENDPOINT='<myUserId>'
export ACTIVATION=00000000-0000-4000-8000-000000000001
printf '%s\n' "$CALL" > "$LAB/fixture/call-id"
export TOKEN=$(cat "$LAB/fixture-secret")
rpc() {
  local proto=$1 method=$2 body=$3
  grpcurl -plaintext \
    -H "authorization: Bearer $TOKEN" -H "x-call-id: $CALL" \
    -import-path api/proto -proto "streamapi/v1/$proto.proto" \
    -d "$body" 127.0.0.1:19090 "streamapi.v1.$method"
}
rpc media MediaService/Subscribe "{\"callId\":\"$CALL\",\"roomName\":\"demo\",\"participantId\":\"$ENDPOINT\",\"activationId\":\"$ACTIVATION\",\"kinds\":[\"MEDIA_KIND_AUDIO\"]}"
```

Если участник публикует и микрофон, и камеру, выполните автоматическую проверку обоих RTP-потоков:

```bash
JITSI_SMOKE=1 go test -v -count=1 ./build/jitsi
```

Ожидаются TrackInfo с endpoint первого участника и RTP с тем же handle. Повторите с MEDIA_KIND_VIDEO и включите демонстрацию экрана. Две одновременные подписки должны использовать одно подключение службы. После закрытия обеих streamapi_media_rooms в /metrics должен уменьшиться до нуля.

```bash
rpc events EventService/Subscribe "{\"callId\":\"$CALL\",\"activationId\":\"$ACTIVATION\"}"
```

Оставьте запрос открытым, затем введите нового участника, включите камеру и выйдите из комнаты. Проверяйте новые participant.joined, track.published, track.unpublished и participant.left. Подписка получает события после подключения.

```bash
rpc actions ActionService/SendEvent "{\"callId\":\"$CALL\",\"activationId\":\"$ACTIVATION\",\"eventName\":\"result.subtitles\",\"participantIds\":[\"$ENDPOINT\"],\"data\":\"hello\"}"
```

Повторите с неизвестным endpoint (NotFound), пустым секретом (Unauthenticated) и секретом другой активации (PermissionDenied). Для проверки participant.remove укажите ID второго тестового участника. Укажите `microphone.mute` и пустое поле data, чтобы выключить микрофон указанного участника через Jicofo. Для команды `participant.permissions.update` запустите профиль управления правами ниже. При повторном создании комнаты старые подписки должны завершаться, новый meetingId требует новой привязки фикстуры. Сквозная проверка отрисовки в iframe требует UI-адаптера активаций.

Стенд рассчитан на гостевой вход, один MUC-домен, имена комнат в нижнем регистре и конференции без E2EE. Служебный клиент получает источники с JVB, фильтрует их перед выдачей и запрашивает видео до 720p. Поскольку Jitsi может смешивать микрофон и звук экрана, для аудио требуются оба разрешения. Для идентификации источников используется Jingle от focus. Переписывание SSRC отключено в профиле стенда.

```bash
./build/jitsi/local.sh logs --tail=80 streamapi prosody
./build/jitsi/local.sh down
```

## Управление правами

Для медиа, событий, mute и удаления участника можно использовать базовые образы с `JITSI_PERMISSIONS=0`. Версии JVM-компонентов соответствуют образам stable-11509-2. Jicofo основан на теге 1233. JVB основан на коммите f8efaa72c.

```bash
export JITSI_PERMISSIONS=1
./build/jitsi/local.sh up
```

Скрипт собирает архивы Maven и монтирует их в соответствующие контейнеры. Если они уже собраны после последних правок, `JITSI_USE_EXISTING_BUILDS=1` пропускает сборку. При переходе между профилями откройте звонок заново, чтобы оба браузера получили новое значение p2p.enabled и новый meetingId.

С обновлёнными CALL, ENDPOINT и TOKEN запустите проверку, которая дождётся RTP аудио и видео, запретит публикацию во время подписки, проверит остановку потока и вернёт исходные разрешения.

```bash
JITSI_SMOKE=1 go test -v -count=1 ./build/jitsi
```

Для отдельной проверки измените права одного endpoint перед отправкой сообщения, сменой имени и получением видео от второго участника. После проверки снимите ограничения тем же запросом со значениями true.

```bash
rpc actions ActionService/SendEvent "{\"callId\":\"$CALL\",\"activationId\":\"$ACTIVATION\",\"eventName\":\"participant.permissions.update\",\"participantIds\":[\"$ENDPOINT\"],\"data\":\"{\\\"canSubscribe\\\":false,\\\"canPublishData\\\":false,\\\"canUpdateMetadata\\\":false}\"}"
```

Проверьте, что у ограниченного клиента остановились счётчики входящего RTP, второй участник не получил его сообщение, а его имя у второго участника осталось прежним. В управляемом профиле оба клиента используют JVB и при двух участниках. При включении P2P только в конфигурации браузеров Prosody отклоняет Jingle между endpoint.
