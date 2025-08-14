import asyncio
import json
import os
import time
from typing import List

from aiokafka import AIOKafkaProducer

# Конфигурация через env или значения по умолчанию
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9094")
TOPIC_MESSAGES = os.getenv("TOPIC_MESSAGES", "messages")
TOPIC_BLOCKED_USERS = os.getenv("TOPIC_BLOCKED_USERS", "blocked_users")
TOPIC_CENSORED_WORDS = os.getenv("TOPIC_CENSORED_WORDS", "censored_words")


def _json_serializer(value) -> bytes:
    """Сериализация словаря в JSON-байты (UTF-8)."""
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


async def send_block_events(producer: AIOKafkaProducer, events: List[dict]):
    """Отправляет события блокировок по ключу recipient_id."""
    for evt in events:
        key = (evt.get("recipient_id") or "").encode("utf-8")
        await producer.send_and_wait(TOPIC_BLOCKED_USERS, key=key, value=_json_serializer(evt))
        print(f"block_event sent: recipient={evt['recipient_id']} user={evt['blocked_user_id']} add={evt['blocked']}")


async def send_censor_config(producer: AIOKafkaProducer, words: List[str]):
    """Отправляет список запрещённых слов (глобальная конфигурация)."""
    payload = {"words": words, "ts": time.time()}
    await producer.send_and_wait(TOPIC_CENSORED_WORDS, key=b"global", value=_json_serializer(payload))
    print(f"censor_config sent: words={words}")


async def send_messages(producer: AIOKafkaProducer, messages: List[dict]):
    """Отправляет пользовательские сообщения в входной топик."""
    for m in messages:
        await producer.send_and_wait(TOPIC_MESSAGES, value=_json_serializer(m))
        print(f"message sent: id={m['message_id']} from={m['sender_id']} to={m['recipient_id']} text='{m['text']}'")


async def main():
    # Подключаемся к брокеру и отправляем тестовый сценарий
    print(f"producer starting | broker={KAFKA_BROKER}")
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER)
    await producer.start()
    try:
        # Стартовая цензура
        await send_censor_config(producer, ["spam", "badword", "xxx"])      

        # Блокировки
        block_events = [
            {"recipient_id": "user_b", "blocked_user_id": "user_a", "blocked": True, "ts": time.time()},
            {"recipient_id": "user_c", "blocked_user_id": "user_x", "blocked": True, "ts": time.time()},
        ]
        await send_block_events(producer, block_events)

        # Пакет 1
        now = time.time()
        messages = [
            {"message_id": "m1", "sender_id": "user_a", "recipient_id": "user_b", "text": "hello there", "ts": now},
            {"message_id": "m2", "sender_id": "user_d", "recipient_id": "user_b", "text": "this is spam message", "ts": now},
            {"message_id": "m3", "sender_id": "user_a", "recipient_id": "user_b", "text": "badword is here", "ts": now},
            {"message_id": "m4", "sender_id": "user_x", "recipient_id": "user_c", "text": "xxx should be masked", "ts": now},
            {"message_id": "m5", "sender_id": "user_z", "recipient_id": "user_c", "text": "clean text", "ts": now},
        ]
        await send_messages(producer, messages)

        # Обновление цензуры и пакет 2
        await send_censor_config(producer, ["spam", "xxx", "curse"])
        messages2 = [
            {"message_id": "m6", "sender_id": "user_d", "recipient_id": "user_b", "text": "curse words shouldn't pass", "ts": time.time()},
            {"message_id": "m7", "sender_id": "user_a", "recipient_id": "user_b", "text": "hello again", "ts": time.time()},
        ]
        await send_messages(producer, messages2)
        print("producer finished")

    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())


