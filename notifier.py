# notifier.py
import requests
from threading import Thread

class Notifier:
    def __init__(self, telegram_token=None, telegram_chat_id=None):
        self.telegram_token = telegram_token
        self.telegram_chat_id = telegram_chat_id

    def notify_telegram(self, message: str):
        if not self.telegram_token or not self.telegram_chat_id:
            print("⚠️ Telegram no configurado.")
            return
        # Thread(target=self._send_telegram, args=(message,), daemon=True).start()
        self._send_telegram(message)

    def _send_telegram(self, message: str):
        url = f"https://api.telegram.org/bot{self.telegram_token}/sendMessage"
        data = {
            "chat_id": self.telegram_chat_id,
            "text": message,
            "parse_mode": "Markdown"
        }
        try:
            response = requests.post(url, data=data, timeout=10)
            if response.status_code != 200:
                print(f"❌ Error al notificar: {response.text}")
        except Exception as e:
            print(f"❌ Error al notificar a Telegram: {e}")
