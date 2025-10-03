# kafka_notifier.py

import os
import json
from kafka import KafkaProducer
from notifier import Notifier

# Colores ANSI para mensajes en consola
COLOR_GREEN = '\033[0;32m'
COLOR_RED = '\033[0;31m'
COLOR_RESET = '\033[0m'

notifier = Notifier(
    telegram_token=os.getenv("TELEGRAM_TOKEN"),
    telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID")
)

class KafkaNotifier:
    def __init__(self, kafka_server=None):
        self.kafka_server = kafka_server or os.getenv("DOCKER_KAKFA_SERVER")
        self.producer = None
        self._initialize_producer()

    def _initialize_producer(self):
        try:
            if not self.kafka_server:
                raise ValueError("Kafka server is not defined. Please provide it as an argument or set the DOCKER_KAKFA_SERVER environment variable.")

            self.producer = KafkaProducer(
                bootstrap_servers=[self.kafka_server],
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            print(f"{COLOR_GREEN}[INFO] KafkaNotifier initialized with server {self.kafka_server}{COLOR_RESET}")

        except Exception as e:
            print(f"{COLOR_RED}[ERROR] Failed to initialize Kafka producer: {e}{COLOR_RESET}")
            self.producer = None
            error_msg = (
                f"*❌ Failed to initialize Kafka *\n"
                f"*File:* `kafka_notifier.py`\n"
                f"*Method:* `_initialize_producer`\n"
                f"*KafkaServer:* `{self.kafka_server}`\n"
                f"*Error:* `{str(e)}`"
            )
            notifier.notify_telegram(error_msg)

    def send_message(self, topic, message):
        if self.producer is None:
            print(f"{COLOR_RED}[WARN] Kafka producer not initialized, attempting reconnection...{COLOR_RESET}")
            error_msg = (
                f"*❌ 🚦 Kafka producer not initialized, attempting reconnection... 🟡 🍻 *\n"
                f"*File:* `kafka_notifier.py`\n"
                f"*Method:* `send_message`\n"
                f"*KafkaServer:* `{self.kafka_server}`\n"
            )
            notifier.notify_telegram(error_msg)
            self._initialize_producer()

        if self.producer is None:
            print(f"{COLOR_RED}[ERROR] Kafka producer still not initialized after reconnection attempt{COLOR_RESET}")
            error_msg = (
                f"*❌ Kafka producer not initialized (after retry)*\n"
                f"*File:* `kafka_notifier.py`\n"
                f"*Method:* `send_message`\n"
                f"*KafkaTopic:* `{topic}`\n"
                f"*KafkaMessage:* `{message}`"
            )
            notifier.notify_telegram(error_msg)
            return

        try:
            self.producer.send(topic, message)
            self.producer.flush()
            print(f"{COLOR_GREEN}✅ [INFO] Mensaje enviado correctamente a Kafka : Topic = {topic} 👌{COLOR_RESET}")
        except Exception as e:
            print(f"{COLOR_RED}❌ [ERROR] Error al enviar mensaje a Kafka: {e} 👎{COLOR_RESET}")
            error_msg = (
                f"*❌ Error al enviar mensaje a Kafka *\n"
                f"*File:* `kafka_notifier.py`\n"
                f"*Method:* `send_message`\n"
                f"*KafkaTopic:* `{topic}`\n"
                f"*Error:* `{str(e)}`"
            )
            notifier.notify_telegram(error_msg)
            self.producer = None  # Forzar reintento en el siguiente mensaje
