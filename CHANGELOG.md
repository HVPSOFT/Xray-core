# Журнал изменений форка HVPSOFT/Xray-core

Только наши изменения (ветка форка `hitwave` и ветка задачи `task/DEV-23`); история апстрима
XTLS/Xray-core не перечисляется — она в `git log` до `v26.3.27`. Свежие записи — сверху; в скобках —
коммиты ветки. Обоснования — в `doc/adr/` проекта tunnel-gobridge (ADR-0003, ADR-0005, ADR-0011) и в
материалах задачи DEV-23.

## 2026-12-29 — `obf-xray-auto` (ветка задачи от `task/DEV-23`, база — `hitwave`, v26.10.21)

### Изменено

- Ветка `task/DEV-23` влита в `origin/hitwave` (v26.10.21): в ядро приехали 338 коммитов апстрима —
  новое шифрование VLESS (`vlessenc`), переписанный WireGuard (`netstack.go` вместо `tun.go`/`gvisortun`),
  `x/net v0.61.0`, `go 1.27`, отмена висящих проб в `burst` (`ca4b156b`), статистика соединений.
  Конфликты: `proxy/wireguard/*`, `infra/conf/wireguard.go`, `app/observatory/burst/healthping.go`,
  `go.mod`/`go.sum`.

### Добавлено

- `obfp` перенесён на переписанный WireGuard: `bind.obf` отключает зануление байт 1..3 заголовка при
  приёме; `wrapObfBind` оборачивает bind перед `device.NewDevice` и у клиента, и у инбаунда;
  `DeviceConfig.obfp = 100` (proto + перегенерированный `config.pb.go`), `WireGuardConfig.obfp`
  (`"obfp"` рядом с `"reserved"` не используется). Проверено на стенде: OBF-точка через `wgob`,
  два `obfp` в инбаундах xray, негативный контроль без `obfp` — как раньше.
- `go.mod`/`go.sum`: версии `hitwave` плюс `cbor v2.9.0`, `wgobfgo`, `wgobfparams` и `replace` на
  `../wgob*`.

### Исправлено

- `app/observatory/burst/healthping.go`: отмена контекста из `ca4b156b` оставлена, и `StartScheduler`
  теперь берёт **новый** `context.WithCancel` от родителя, сохранённого в `NewHealthPing`: после
  `StopScheduler` (пауза через `SetObservatoryRunning(false)`) прежний контекст мёртв, и возобновлённый
  планировщик и `CheckObservatory` не делали бы ни одной пробы. Проверено харнессом: после
  `SetObservatoryRunning(true)` `CheckObservatory("r-01")` даёт `alive=true`.
- Наши `probeBatch`/`lazy`, потоковый `PutResult` и маркеры пробы в логе перенесены на новый
  `doCheck(ctx, …)` (останов таймеров по `ctx.Done()`), тесты `healthping_test.go` сохранены.
- `transport/internet/splithttp`: после слияния при ошибке `OpenStream` соединение не закрывалось —
  `conn.Close()` потерян на трёх выходах `dialer.go` (`stream-one`, `stream-down`, `stream-up`), из-за
  чего `XmuxClient.Running` оставался посчитанным и `maybeClose` никогда не закрывал вытесненный
  клиент; `splitConn.Close()` потерял nil-проверки сторон и возвращал ошибку writer'а вместо ошибки
  reader'а (при упавшем только reader'е — `nil`). Возвращено как в `4242fa0b`/`b8eb50c5`, и
  усилено: `Close()` освобождает обе стороны, а ошибки соединяет `errors.Join(reader, writer)` —
  ошибка reader'а сообщается всегда и не теряется за ошибкой writer'а; тесты `close_test.go` —
  `e2a1b90e`, `2dfd234a`.
- `proxy/socks`: старый `association_test.go` (`3f3f933c`, 160 строк) ушёл вместе с нашим кодом
  ассоциаций — апстрим (`#6149`, `#6325`) сделал то же самое сам (`TempUDPConn`, свой сокет на
  ассоциацию). Новый `association_test.go` проверяет ассоциацию на апстримном relay: живёт, пока
  открыта управляющая TCP-связь, и заканчивается с её закрытием или с концом outbound-линка —
  `e2a1b90e`.
- `check-proto` в CI форка (сравнивает первые 4 строки каждого `*.pb.go` с `core/config.pb.go`:
  `protoc-gen-go v1.36.11`, `protoc v6.33.5`) падал на наших перегенерированных файлах:
  `proxy/wireguard/config.pb.go` был перегенерирован `protoc-gen-go v1.36.12` и локальным
  `protoc 3.9.1`, `app/observatory/burst/config.pb.go` нёс `protoc 3.9.1` ещё из `task/DEV-23`. Оба
  перегенерированы `protoc 33.5` + `protoc-gen-go v1.36.11` (тело файлов байт-в-байт то же, меняется
  только заголовок) — `ebf85fd2`.

## 2026-12-29 — `task/DEV-23`

### Исправлено

- `app/observatory/burst`: результат пробы кладётся в observatory **сразу по ответу**, а не в конце
  партии. Партии, добавленные в `b0f01537`, сначала собирали результаты всей партии и только потом
  делали `PutResult`, поэтому живая точка, ответившая за 50 мс, не была видна, пока сосед по партии
  не дойдёт до таймаута (3 с при `timeout: 3s`, замерено) — первые соединения сессии всё это время
  уходили в `fallbackTag`. Возвращено потоковое `PutResult` (как в одиночной партии апстрима);
  собранный срез остался только для решения «стоп по живой партии». Тест
  `TestProbePutsResultsAsTheyArrive` (подменённый dialer: живой тег должен попасть в `Results`, пока
  висящий тег той же партии ещё ждёт) — `57428a7d`; в нём подменённый `tagged.Dialer` возвращается на
  место только после того, как проверка завершилась (`-race` чистый) — `33a06e83`.
- `app/observatory/burst`: клэмп `pingConfig.interval` сравнивал `time.Duration` (наносекунды) с
  голым `10`, то есть с 10 **нс**, и потому не срабатывал никогда — `interval: 500ms` оставался
  полусекундой. Теперь `< 10*time.Second` (10 с), как в upstream `ca4b156b` (PR #6106). Отмена
  висящих проб через контекст из `ca4b156b` намеренно **не взята**: `libXray.SetObservatoryRunning`
  перезапускает планировщик на том же `HealthPing`, и после паузы он унаследовал бы отменённый
  контекст — пробы не пошли бы вовсе. Тесты: `TestNewHealthPingIntervalClamp` — `73b24edd`.
- `gofmt` новых полей `HealthPingSettings` — `90bc6187`.

### Добавлено

- `HealthPingConfig`: `probeBatch` (сколько outbound'ов проверять за раз; `0` — все сразу, как
  раньше) и `lazy` (остановиться после первой партии, в которой есть живой outbound). Файлы:
  `app/observatory/burst/config.proto` и перегенерированный `config.pb.go`, проброс в
  `infra/conf/router_strategy.go` (`healthCheckSettings`), партии в
  `app/observatory/burst/healthping.go` (`splitBatches`, `anyAlive`, `probeTags`), тесты
  `healthping_test.go` — `b0f01537`.
- Отладочные маркеры пробы в логе вместо одной строки `checking <tag>`: `health check start: <tag>`
  и `health check end: <tag> in <elapsed>, rtt <rtt>` (или `error: …` / `network is down`) — по ним
  видно, какая проба зависла, а какая упала быстро — `b0f01537`.

### Изменено

- Непроверенные теги партий не попадают в `Results` → их нет в `ObservationResult`, и `leastLoad`
  не видит их, пока до них не дойдёт очередь; с `roundRobin` `lazy` сочетать нельзя (он считает
  непроверенные теги живыми). Случайный разброс времени плановой проверки (`duration`) теперь только
  у первой партии — следующие стартуют сразу по завершении предыдущей.

## 2026-09-16 — `task/DEV-23` (черри-пики из `origin/xray-wg-obf`)

### Обфускация WireGuard (`c11e9426`)

- Обфускация WireGuard по полю `obfp` у `wireguard`-outbound и `wireguard`-inbound: `proxy/wireguard/obf.go`,
  поле `obfp` в `proxy/wireguard/config.proto` (+ `config.pb.go`), `infra/conf/wireguard.go`
  (`obfp` + запрет вместе с `reserved`), обёртка bind'а в `client.go`/`server.go`, `bind.go` не
  зануляет байты 1..3 при обфускации — `c11e9426` (оригинал `cc345f13`, bountyHntr).

### Плоская раскладка `deps/` (`e66085bf`)

- `go.mod`: `replace` на плоскую раскладку `../wgobfgo`, `../wgobfparams`, `../wgob`; вложенные
  сабмодули (`wgob`, `wgobfgo`, `wgobfparams`) убраны — они уже лежат соседями в `deps/` проекта
  tunnel-gobridge — `e66085bf` (оригинал `7bbabfac`, gandi47).

## Ранее — ветка `hitwave` (до `task/DEV-23`)

Правки форка под мобильный клиент, на которых основана `task/DEV-23`:

- `4242fa0b` (2026-07-25) — iOS Memory leak on xhttp patch;
- `b8eb50c5` (2026-09-18) — XHTTP: force-close global dialers on teardown; shorter UDP idle for the phone;
- `de9e9344` (2026-09-24) — UDP relay ends with its link; non-IP DNS queries get NOERROR, not REFUSED;
- `3f3f933c` (2026-09-24) — socks: each UDP ASSOCIATE gets its own socket, alive as long as its TCP.
