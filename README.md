# OraCache Playground

Запиши ключ в одном регионе, прочитай его в другом и останови лидера под нагрузкой. Нужен Docker с Compose v2 и BuildKit. Go и Make на хосте не нужны.

При первом запуске Docker скачивает готовый образ [генератора нагрузки](https://github.com/OraCache/loadgen) из GHCR без авторизации. [Сервер и CLI](https://github.com/OraCache/petruekhin-vibe/commit/7b156b61051dc2124ff01f3d069b714ada0438c1) пока собираются из закреплённой версии [PR #145](https://github.com/OraCache/OraCache/pull/145). Нужен доступ к GHCR, GitHub, Docker Hub, Go proxy и репозиториям Alpine. Повторный запуск использует локальные образы.

```sh
git clone https://github.com/OraCache/playground.git
cd playground
docker compose up -d --wait
```

Открой [Grafana](http://127.0.0.1:3000/d/oracache-mvp). Дай Prometheus собрать несколько точек. В терминале запусти `docker compose logs -f loadgen`. Ctrl+C остановит просмотр логов, но не генератор.

```text
                  Регион A                         Регион B
                  Gateway A                        Gateway B
                      │                                │
Шард 0   demo:1   a-1     a-2     a-3     ─────►   b-1     b-2     b-3
Шард 1   demo:0   a-s1-1  a-s1-2  a-s1-3  ─────►   b-s1-1  b-s1-2  b-s1-3
```

Каждая тройка выбирает своего лидера Raft. Control Plane сообщает шлюзам маршруты. Записи идут в A, даже если клиент обратился к Gateway B. Стрелки показывают асинхронную доставку: подтверждение записи в A не означает, что B уже применил её. Оба региона работают на одной машине, без имитации сетевой задержки.

## Два ключа, два шарда

```sh
docker compose exec oractl sh
```

Внутри контейнера адрес Gateway A уже задан в `ORACACHE_ENDPOINT`:

```sh
oractl put demo:1 blue
oractl put demo:0 green
oractl get demo:1
oractl get demo:0
```

Успешная запись возвращает `PUT_STATUS_OK`, чтение — `GET_STATUS_HIT`. CLI выводит JSON. Поле `data` содержит байты в Base64. Ключи выбраны по `xxhash64(key) % 2`, поэтому попадают в разные шарды.

## Доставка в B

В той же оболочке:

```sh
oractl put demo:1 orange
ORACACHE_ENDPOINT="$REGION_B" oractl get demo:1
exit
```

Сравни `rev` с последней записью и проверь `servedBy.region`: нужен `region-b`. Сам адрес Gateway B не доказывает локальное чтение: при отставании шлюз может обратиться к A. Если получил `GET_STATUS_MISS` или старую версию, повтори чтение через несколько секунд. Чтобы прочитать сохранённую версию, укажи её номер: `oractl get demo:1 --rev=839` (замени `839` на свою первую ревизию).

## Как растёт очередь репликации

На хосте приостанови шесть процессов B. Дай генератору поработать несколько секунд и посмотри на панель «Outbox: ожидают подтверждения».

```sh
docker compose pause b-1 b-2 b-3 b-s1-1 b-s1-2 b-s1-3
docker compose exec oractl oractl put demo:1 pending
sleep 6
docker compose unpause b-1 b-2 b-3 b-s1-1 b-s1-2 b-s1-3
docker compose exec oractl sh -c 'ORACACHE_ENDPOINT="$REGION_B" oractl get demo:1'
```

Запись в A не ждёт B. После возобновления процессов очередь сокращается. Повторяй последнюю команду, пока B не вернёт ту же ревизию. Здесь важна именно пауза: она сохраняет память процессов.

## Что произойдёт при потере лидера

На таймлайне Grafana найди лидера среди `a-1`, `a-2`, `a-3`. Подставь его имя вместо `a-2`. Команды ниже выполняй на хосте.

```sh
docker compose stop a-2
docker compose exec oractl oractl get demo:0
docker compose exec oractl oractl get demo:1
docker compose exec oractl oractl put demo:1 violet
```

Шард 1 сохраняет своего лидера. В шарде 0 оставшиеся два участника могут выбрать нового. Во время выборов возможны ошибки запросов. Сравни роли, задержки и ошибки с логами генератора. После выборов повтори чтение через тот же Gateway.

**Не запускай остановленную ноду обратно в живую группу.** Она хранит состояние в памяти. Для следующего опыта пересоздай весь учебный стенд. Эти команды удалят данные и тома текущего Compose-проекта:

```sh
docker compose down -v
docker compose up -d --wait
```

## Нагрузка и вытеснение

В `loadgen` работает штатный `storage-load`. По умолчанию он заполняет 256 ключей значениями по 10 КиБ, прогревает кэш и запускает три ступени по 20 секунд через Gateway A. Цель каждой ступени — 1000 GET/с и 50 PUT/с. Docker повторяет завершившийся прогон с новым набором ключей. Между прогонами есть пауза на запуск и заполнение. Это демонстрация, а не замер производительности выделенного кластера.

```sh
docker compose stop loadgen
docker compose start loadgen
docker compose logs -f loadgen
```

В `responses_per_instance` видны оба шарда. Сравни `target_rps`, `sent_rps` и `ok_rps`. В `outcomes` статус `Unavailable` означает ошибку RPC, `scheduler_late` — пропущенный генератором запрос, `GET_STATUS_MISS` — отсутствие ключа.

Чтобы изменить настройки, скопируй `.env.example` в `.env` перед запуском. `LOAD_READ_RPS` — от 20 до 10000 с шагом 20, частота PUT в 20 раз меньше. `LOAD_KEYS` — от 1 до 10000. `LOAD_STEP` — от `1s` до `60s` с целым числом секунд. `GRAFANA_PORT` меняет порт на хосте.

`ORACACHE_MAX_BYTES` задаёт бюджет данных каждой ноды (по умолчанию 1 ГиБ), а не потолок памяти контейнера. Для журнала Raft, снимков и Go нужна дополнительная память. Не меняй бюджет отдельных участников работающей группы.

Для опыта с вытеснением начни с пустого стенда. Первая команда удаляет данные этого Compose-проекта.

```sh
docker compose down -v
ORACACHE_MAX_BYTES=1048576 LOAD_STEP=5s docker compose up -d --wait
docker compose logs -f loadgen
```

При 1 МиБ на ноду набор ключей не помещается. Сравни число `GET_STATUS_MISS` с исходным прогоном. Для завершения выйди из просмотра логов и выполни `docker compose down -v`.
