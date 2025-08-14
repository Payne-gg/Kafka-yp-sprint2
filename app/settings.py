import os


KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9094")
APP_ID = os.getenv("FAUST_APP_ID", "faust-message-processor")
FAUST_WEB_PORT = int(os.getenv("FAUST_WEB_PORT", "6066"))

TOPIC_MESSAGES = os.getenv("TOPIC_MESSAGES", "messages")
TOPIC_FILTERED = os.getenv("TOPIC_FILTERED", "filtered_messages")
TOPIC_BLOCKED_USERS = os.getenv("TOPIC_BLOCKED_USERS", "blocked_users")
TOPIC_CENSORED_WORDS = os.getenv("TOPIC_CENSORED_WORDS", "censored_words")


