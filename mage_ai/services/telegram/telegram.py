import requests

from mage_ai.services.telegram.config import TelegramConfig
from mage_ai.shared.http_timeout import HTTP_TIMEOUT_SECONDS


def send_telegram_message(config: TelegramConfig, message: str, title: str) -> None:
    summary = (
        "<b>{title}</b>\n\n"
        "{message}"
    ).format(title=title, message=message)

    payload = {
        "text": summary,
        "parse_mode": "HTML"
    }

    requests.post(
        url=config.webhook_url,
        json=payload, timeout=HTTP_TIMEOUT_SECONDS
    )
