## Kafka Streaming: Блокировки и цензура (Faust)

### Описание
Приложение на Python (Faust) обрабатывает поток сообщений из Kafka и реализует:
- списки блокировок по получателю (пользователь может блокировать других);
- цензуру по списку запрещённых слов (динамически обновляемый список);
- маршрутизацию только не заблокированных сообщений в `filtered_messages` с применённой цензурой.

Топики Kafka:
- `messages` — входящие сообщения,
- `filtered_messages` — сообщения после фильтрации и цензуры (только не заблокированные),
- `blocked_users` — события о блокировках (компактный топик),
- `censored_words` — конфигурация запрещённых слов (компактный топик).

### Архитектура и классы
- `app/models.py`:
  - `Message`: входящее сообщение.
  - `FilteredMessage`: результат обработки сообщения.
  - `BlockEvent`: событие блокировки (добавление/удаление из чёрного списка получателя).
  - `CensorConfig`: конфигурация цензуры (список слов).
- `app/main.py`:
  - Faust `App` с агентами:
    - `blocked_users_agent`: обновляет таблицу `blocked_users_table` по событиям `BlockEvent`.
    - `censored_words_agent`: обновляет таблицу `censored_words_table` с набором запрещённых слов.
    - `processor`: основной поток обработки `Message` → фильтр по блокировкам → цензура → отправка в `filtered_messages` (если не заблокировано).

Персистентное состояние:
- `blocked_users_table`: ключ — `recipient_id`, значение — множество `blocked_user_id`.
- `censored_words_table`: ключ — `global`, значение — множество запрещённых слов.

### Требования
- Python 3.11+
- Docker, Docker Compose
- WSL2 (Windows 11)

### Установка и запуск

#### Вариант A: Docker Compose
1. Собрать и поднять:
```bash
cd Kafka_2
docker compose up -d --build
```
2. UI:
- Kafka UI: http://localhost:8080
- Faust web: http://localhost:6066

3. Проверка топиков:
- В Kafka UI убедитесь, что есть `messages`, `filtered_messages`, `blocked_users`, `censored_words`.

4. Запуск тестовых данных (одноразовый контейнер Python в сети compose):
```bash
docker run --rm --network kafka_2_default -e KAFKA_BROKER=kafka:9092 -v $(pwd):/work -w /work python:3.11-slim bash -lc "pip install --no-cache-dir -r requirements.txt && python app/test_producers.py"
```

#### Вариант B: Локально (WSL)
1. Создать и активировать виртуальное окружение:
```bash
cd Kafka_2
python3 -m venv .venv
source .venv/bin/activate
```
2. Установить зависимости:
```bash
pip install -r requirements.txt
```
3. Запустить Kafka стэк через Docker (если локально запускаете только приложение):
```bash
docker compose up -d kafka zookeeper kafka-ui kafka-init
```
4. Запустить Faust приложение локально:
```bash
export KAFKA_BROKER=localhost:9094
faust -A app.main worker -l info -p 6066
```

5. Отправить тестовые данные из venv:
```bash
python app/test_producers.py
```

### Формат сообщений
- `messages` (value):
```json
{
  "message_id": "m1",
  "sender_id": "user_a",
  "recipient_id": "user_b",
  "text": "hello there",
  "ts": 1710000000.0
}
```
- `blocked_users` (key: optional, value):
```json
{
  "recipient_id": "user_b",
  "blocked_user_id": "user_a",
  "blocked": true,
  "ts": 1710000001.0
}
```
- `censored_words` (key: "global", value):
```json
{
  "words": ["spam", "badword", "xxx"],
  "ts": 1710000002.0
}
```
- `filtered_messages` (value):
```json
{
  "message_id": "m2",
  "sender_id": "user_d",
  "recipient_id": "user_b",
  "text": "this is **** message",
  "ts": 1710000000.0,
  "blocked": false,
  "censored": true,
  "censor_hits": ["spam"]
}
```

### Тестовые данные и проверка
Используйте скрипт `app/test_producers.py`.
1. Активируйте окружение или используйте контейнер с Kafka доступным на `localhost:9094`.
2. Запустите скрипт:
```bash
python app/test_producers.py
```
Скрипт отправит:
- конфигурацию цензуры `["spam", "badword", "xxx"]`;
- события блокировок для `user_b` и `user_c`;
- пакет сообщений `m1..m5`;
- обновит цензуру `["spam", "xxx", "curse"]` и отправит `m6..m7`.

Ожидание:
- Сообщения от `user_a` к `user_b` будут заблокированы и не попадут в `filtered_messages`.
- Слова из списка будут замаскированы звёздочками.

Проверка результата:
- Через Kafka UI откройте топик `filtered_messages` и убедитесь, что пришли только не заблокированные сообщения, а запрещённые слова замаскированы.

- Либо через консольный consumer из контейнера Kafka:
```bash
docker exec -it kafka_2-kafka-1 bash -lc "/opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic filtered_messages --from-beginning --timeout-ms 15000 --property print.value=true"
```

### Полезные команды
- Логи процессора:
```bash
docker compose logs -f processor
```
- Пересобрать и перезапустить:
```bash
docker compose up -d --build processor
```
- Остановить всё:
```bash
docker compose down -v
```

### Примечания
- Топики `blocked_users` и `censored_words` созданы как компактные — последние состояния персистентны, что обеспечивает сохранение списков.
- Приложение использует типизацию записей Faust. Внешние продюсеры отправляют JSON, совместимый с сериализацией Faust.

### Репозиторий: полезные файлы
- `.gitignore` — исключает артефакты окружения/IDE/сборки и локальные данные Faust.
- `requirements.txt` — зафиксированные версии (совместимы между собой и с Faust Streaming 0.10.13).
- `Dockerfile` — сборка контейнера процессора.
- `docker-compose.yml` — Zookeeper, Kafka, Kafka UI, процессор и инициализация топиков.


