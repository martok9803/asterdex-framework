import requests


class TelegramReporter:
    def __init__(self, token: str, chat_id: str):
        self.token = token
        self.chat_id = chat_id

    def send(self, text: str, parse_mode: str = "HTML"):
        if not self.token or not self.chat_id:
            return
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        payload = {"chat_id": self.chat_id, "text": text, "disable_web_page_preview": True}
        if parse_mode:
            payload["parse_mode"] = parse_mode
        try:
            requests.post(url, json=payload, timeout=10)
        except Exception:
            # Fallback: retry without parse_mode if HTML causes issues
            if parse_mode:
                payload.pop("parse_mode", None)
                try:
                    requests.post(url, json=payload, timeout=10)
                except Exception:
                    pass
