from __future__ import annotations

import faust
from typing import List, Set

from .models import BlockEvent, CensorConfig, FilteredMessage, Message
from .settings import (
    APP_ID,
    FAUST_WEB_PORT,
    KAFKA_BROKER,
    TOPIC_BLOCKED_USERS,
    TOPIC_CENSORED_WORDS,
    TOPIC_FILTERED,
    TOPIC_MESSAGES,
)


app = faust.App(
    id=APP_ID,
    broker=f"kafka://{KAFKA_BROKER}",
    web_port=FAUST_WEB_PORT,
    topic_partitions=3,
)


message_topic = app.topic(TOPIC_MESSAGES, value_type=Message)
filtered_topic = app.topic(TOPIC_FILTERED, value_type=FilteredMessage)

blocked_users_topic = app.topic(TOPIC_BLOCKED_USERS, key_type=str, value_type=BlockEvent)
censored_words_topic = app.topic(TOPIC_CENSORED_WORDS, key_type=str, value_type=CensorConfig)


blocked_users_table = app.Table(
    "blocked_users_table",
    default=list,
    partitions=3,
)

censored_words_table = app.Table(
    "censored_words_table",
    default=list,
    partitions=1,
)


def normalize_word(word: str) -> str:
    """Нормализует слово для сопоставления (обрезка и приведение к нижнему регистру)."""
    return word.strip().lower()


@app.agent(blocked_users_topic)
async def blocked_users_agent(events):
    """Обновляет таблицу блокировок по событиям `BlockEvent`."""
    async for event in events:  # type: BlockEvent
        key = event.recipient_id
        current_list = blocked_users_table.get(key) or []
        current: Set[str] = set(current_list)
        if event.blocked:
            action = "ADD"
            current.add(event.blocked_user_id)
        else:
            action = "REMOVE"
            current.discard(event.blocked_user_id)
        blocked_users_table[key] = sorted(current)
        app.log.info(
            "blocklist update | recipient=%s action=%s user=%s size=%d",
            key,
            action,
            event.blocked_user_id,
            len(current),
        )


@app.agent(censored_words_topic)
async def censored_words_agent(events):
    """Обновляет набор запрещённых слов (глобальная конфигурация цензуры)."""
    async for config in events:  # type: CensorConfig
        normalized = {normalize_word(w) for w in config.words}
        words_sorted = sorted(list(normalized))
        censored_words_table["global"] = words_sorted
        app.log.info("censor config updated | size=%d words=%s", len(words_sorted), words_sorted[:10])


def censor_text(text: str, banned: Set[str]) -> (str, List[str]):
    """Маскирует слова из запрещённого набора и возвращает список совпадений."""
    if not banned:
        return text, []
    words = text.split()
    hits: List[str] = []
    censored_tokens: List[str] = []
    for token in words:
        token_norm = normalize_word(token.strip(".,!?;:"))
        if token_norm in banned and token_norm:
            hits.append(token_norm)
            censored_tokens.append("*" * len(token))
        else:
            censored_tokens.append(token)
    return " ".join(censored_tokens), hits


@app.agent(message_topic)
async def processor(stream):
    """Основной агент: применяет блокировки и цензуру, пересылает только не заблокированное."""
    async for msg in stream:  # type: Message
        app.log.info(
            "incoming | id=%s from=%s to=%s text='%s'",
            msg.message_id,
            msg.sender_id,
            msg.recipient_id,
            msg.text,
        )

        recipient_blocked: Set[str] = set(blocked_users_table.get(msg.recipient_id) or [])
        is_blocked = msg.sender_id in recipient_blocked
        if is_blocked:
            app.log.info(
                "blocked | id=%s from=%s to=%s (sender in recipient blocklist: %s)",
                msg.message_id,
                msg.sender_id,
                msg.recipient_id,
                list(recipient_blocked)[:10],
            )

        banned = set(censored_words_table.get("global") or [])
        censored_text, hits = censor_text(msg.text, banned)
        censored = bool(hits)
        if censored:
            app.log.info(
                "censored | id=%s hits=%s text_before='%s' text_after='%s'",
                msg.message_id,
                hits,
                msg.text,
                censored_text,
            )

        result = FilteredMessage(
            message_id=msg.message_id,
            sender_id=msg.sender_id,
            recipient_id=msg.recipient_id,
            text=censored_text,
            ts=msg.ts,
            blocked=is_blocked,
            censored=censored,
            censor_hits=hits or None,
        )

        if not is_blocked:
            await filtered_topic.send(value=result)
            app.log.info("forwarded | id=%s to=filtered_messages", msg.message_id)
        else:
            app.log.info("dropped | id=%s (blocked)", msg.message_id)


if __name__ == "__main__":
    app.main()


